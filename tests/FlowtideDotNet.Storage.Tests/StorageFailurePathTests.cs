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
using System.Reflection;
using Xunit;

namespace FlowtideDotNet.Storage.Tests
{
    public class StorageFailurePathTests
    {
        private sealed class ByteArrayPage : TestPage
        {
            public byte[] Data { get; }

            public ByteArrayPage(byte[] data)
                : base(data.Length)
            {
                Data = data;
            }
        }

        private sealed class ByteArrayPageSerializer : IStateSerializer<ByteArrayPage>
        {
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;

            public void ClearTemporaryAllocations() { }

            public ByteArrayPage Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                var reader = new SequenceReader<byte>(bytes);
                if (!reader.TryReadLittleEndian(out int dataLen))
                {
                    throw new InvalidOperationException("Corrupt test page.");
                }
                var data = new byte[dataLen];
                if (!reader.TryCopyTo(data))
                {
                    throw new InvalidOperationException("Truncated test page.");
                }
                return new ByteArrayPage(data);
            }

            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);

            public void Dispose() { }

            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;

            public void Serialize(in IBufferWriter<byte> bufferWriter, in ByteArrayPage value)
            {
                var span = bufferWriter.GetSpan(4 + value.Data.Length);
                BinaryPrimitives.WriteInt32LittleEndian(span, value.Data.Length);
                value.Data.CopyTo(span.Slice(4));
                bufferWriter.Advance(4 + value.Data.Length);
            }

            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(bufferWriter, (ByteArrayPage)value);
        }

        private sealed class EmptyMetadata : IStorageMetadata
        {
            public bool Updated { get; set; }
        }

        private sealed class GatedCheckpointSerializer : IStateSerializer<ByteArrayPage>
        {
            private readonly ByteArrayPageSerializer _inner = new ByteArrayPageSerializer();
            public readonly TaskCompletionSource Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            public async Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata
            {
                Entered.TrySetResult();
                await Gate.Task;
            }
            public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
            public ByteArrayPage Deserialize(ReadOnlySequence<byte> bytes, int length) => _inner.Deserialize(bytes, length);
            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => _inner.DeserializeCacheObject(bytes, length);
            public void Dispose() => _inner.Dispose();
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void Serialize(in IBufferWriter<byte> bufferWriter, in ByteArrayPage value) => _inner.Serialize(bufferWriter, value);
            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => _inner.Serialize(bufferWriter, value);
        }

        private sealed class FailingBackendFileCache : IFileCache
        {
            private readonly bool _failFlush;
            public readonly IOException Failure = new IOException("Permanent spill device failure.");
            public int Writes;
            public int Flushes;

            public FailingBackendFileCache(bool failFlush) => _failFlush = failFlush;

            public void Write(long id, SerializableObject value)
            {
                Writes++;
                if (!_failFlush)
                {
                    throw Failure;
                }
                value.Serialize(new ArrayBufferWriter<byte>());
            }

            public void Flush()
            {
                Flushes++;
                throw Failure;
            }

            public ValueTask<ReadOnlyMemory<byte>> Read(long key) => throw new NotSupportedException();
            public ValueTask<T> Read<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject => throw new NotSupportedException();
            public void Free(in long key) { }
            public void FreeAll(IEnumerable<long> keys) { }
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
        }

        private sealed class FailingBackendFileCacheFactory : IFileCacheFactory
        {
            public readonly FailingBackendFileCache Cache;
            public FailingBackendFileCacheFactory(bool failFlush) => Cache = new FailingBackendFileCache(failFlush);
            public IFileCache Create(string name, IMemoryAllocator allocator) => Cache;
        }

        private sealed class DecliningOnceFileCache : IFileCache
        {
            private readonly IFileCache _inner;
            private readonly int _declineAtWriteOrdinal;
            private int _writeOrdinal;
            public int DeclineCount;

            public DecliningOnceFileCache(IFileCache inner, int declineAtWriteOrdinal)
            {
                _inner = inner;
                _declineAtWriteOrdinal = declineAtWriteOrdinal;
            }

            public void Write(long id, SerializableObject serializableObject)
            {
                var ord = Interlocked.Increment(ref _writeOrdinal);
                if (ord == _declineAtWriteOrdinal)
                {
                    Interlocked.Increment(ref DeclineCount);
                    throw new SpillAdmissionDeclinedException("TestBuffer", 4096);
                }
                _inner.Write(id, serializableObject);
            }

            public ValueTask<ReadOnlyMemory<byte>> Read(long pageKey) => _inner.Read(pageKey);
            public ValueTask<T> Read<T>(long pageKey, IStateSerializer<T> serializer) where T : ICacheObject => _inner.Read(pageKey, serializer);
            public void Free(in long pageKey) => _inner.Free(pageKey);
            public void FreeAll(IEnumerable<long> keys) => _inner.FreeAll(keys);
            public void Flush() => _inner.Flush();
            public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
            public void Dispose() => _inner.Dispose();
        }

        private sealed class DecliningOnceFileCacheFactory : IFileCacheFactory
        {
            private readonly IFileCacheFactory _inner;
            private readonly int _declineAtWriteOrdinal;
            public List<DecliningOnceFileCache> Created { get; } = new();

            public DecliningOnceFileCacheFactory(IFileCacheFactory inner, int declineAtWriteOrdinal)
            {
                _inner = inner;
                _declineAtWriteOrdinal = declineAtWriteOrdinal;
            }

            public IFileCache Create(string name, IMemoryAllocator memoryAllocator)
            {
                var cache = new DecliningOnceFileCache(_inner.Create(name, memoryAllocator), _declineAtWriteOrdinal);
                lock (Created) { Created.Add(cache); }
                return cache;
            }
        }

        [Fact]
        public async Task ImpossibleVictimTriggersOnStorageFailureOnceClosesAdmissionAndRecovers()
        {
            var failureCount = 0;
            var firstFailure = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);

            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_failpath_{Guid.NewGuid():N}");
            try
            {
                var options = new StateManagerOptions
                {
                    PersistentStorage = storage,
                    CachePageCount = 0,
                    MinCachePageCount = 0,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir },
                    SerializeOptions = new StateSerializeOptions
                    {
                        CompressionType = CompressionType.Zstd,
                        CompressionMethod = CompressionMethod.Page
                    },
                    SpillStoreOptions = new SpillStoreOptions
                    {
                        MaxRecordBytes = 512
                    },
                    OnStorageFailure = ex =>
                    {
                        if (Interlocked.Increment(ref failureCount) == 1)
                        {
                            firstFailure.TrySetResult(ex);
                        }
                        return Task.CompletedTask;
                    }
                };

                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter("failpath_test"), "failpath", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var serializer = new CompressedStateSerializer<ByteArrayPage>(
                    new ByteArrayPageSerializer(), 3, GlobalMemoryManager.Instance, manager.CodecWorkspacePool, options.SpillStoreOptions.MaxRecordBytes);
                var client = await manager.CreateClientAsync<ByteArrayPage, EmptyMetadata>(
                    "c1", new StateClientOptions<ByteArrayPage> { ValueSerializer = serializer }, GlobalMemoryManager.Instance);

                var bigKey = client.GetNewPageId();
                var oversized = new byte[2048];
                Array.Fill(oversized, (byte)0x5A);
                client.AddOrUpdate(bigKey, new ByteArrayPage(oversized));

                // Eviction hits MaxRecordBytes -> Impossible -> FailStorage -> closes admission without throwing out of ForceCleanup.
                await manager.CacheTable.ForceCleanup();

                var delivered = await firstFailure.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.IsType<SpillCapacityException>(delivered);
                Assert.True(manager.IsEvictionAdmissionClosed);
                Assert.Same(delivered, manager.StorageFailure);

                // Subsequent cleanup passes must NOT retry or re-deliver OnStorageFailure while admission is closed.
                await manager.CacheTable.ForceCleanup();
                await manager.CacheTable.ForceCleanup();
                Assert.Equal(1, Volatile.Read(ref failureCount));

                // Dirty page stayed requeued in cache rather than being dropped.
                Assert.True(client.TryGetCachedValue(bigKey, out var cached));
                Assert.NotNull(cached);
                cached!.Return();

                // Commit must fail with the underlying storage failure as InnerException.
                var commitEx = await Assert.ThrowsAsync<InvalidOperationException>(() => client.Commit().AsTask());
                Assert.Same(delivered, commitEx.InnerException);

                // Recovery via InitializeAsync resets clients, clears the fault, and reopens eviction admission.
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();
                Assert.False(manager.IsEvictionAdmissionClosed);
                Assert.Null(manager.StorageFailure);

                // Normal small page now spills and commits cleanly.
                var smallKey = client.GetNewPageId();
                client.AddOrUpdate(smallKey, new ByteArrayPage(new byte[] { 1, 2, 3, 4 }));
                await manager.CacheTable.ForceCleanup();
                await client.Commit();
                await manager.CheckpointAsync();

                var loaded = await client.GetValue(smallKey);
                Assert.NotNull(loaded);
                Assert.Equal(new byte[] { 1, 2, 3, 4 }, loaded!.Data);
                loaded.Return();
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
        public async Task DeclinedVictimEndsPassAndRequeuesRemainingWithoutFailingStorage()
        {
            var failureCount = 0;
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_decline_{Guid.NewGuid():N}");
            try
            {
                var factory = new DecliningOnceFileCacheFactory(
                    new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = tempDir }),
                    declineAtWriteOrdinal: 2);

                var options = new StateManagerOptions
                {
                    PersistentStorage = storage,
                    CachePageCount = 0,
                    MinCachePageCount = 0,
                    FileCacheFactory = factory,
                    OnStorageFailure = _ =>
                    {
                        Interlocked.Increment(ref failureCount);
                        return Task.CompletedTask;
                    }
                };

                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter("decline_test"), "decline", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = await manager.CreateClientAsync<ByteArrayPage, EmptyMetadata>(
                    "c1", new StateClientOptions<ByteArrayPage> { ValueSerializer = new ByteArrayPageSerializer() }, GlobalMemoryManager.Instance);
                var sync = (SyncStateClient<ByteArrayPage, EmptyMetadata>)client;

                var k1 = client.GetNewPageId();
                var k2 = client.GetNewPageId();
                var k3 = client.GetNewPageId();
                client.AddOrUpdate(k1, new ByteArrayPage(new byte[] { 1 }));
                client.AddOrUpdate(k2, new ByteArrayPage(new byte[] { 2 }));
                client.AddOrUpdate(k3, new ByteArrayPage(new byte[] { 3 }));

                // First cleanup declines at write #2: victim #1 spills, victims #2 and #3 are requeued.
                await manager.CacheTable.ForceCleanup();

                Assert.Equal(1, factory.Created.Single().DeclineCount);
                Assert.Equal(0, Volatile.Read(ref failureCount));
                Assert.False(manager.IsEvictionAdmissionClosed);
                Assert.Single(sync.SpillVersionKeysForTests);
                Assert.Equal(2, manager.CacheTable.Count);

                // Next cleanup pass spills the two requeued victims cleanly.
                await manager.CacheTable.ForceCleanup();
                Assert.Equal(3, sync.SpillVersionKeysForTests.Count);
                Assert.Equal(0, manager.CacheTable.Count);

                // Every page reads back with intact contents.
                foreach (var (key, expected) in new[] { (k1, (byte)1), (k2, (byte)2), (k3, (byte)3) })
                {
                    var p = await client.GetValue(key);
                    Assert.NotNull(p);
                    Assert.Equal(expected, p!.Data[0]);
                    p.Return();
                }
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
        public async Task OnStorageFailureDelegateIsCopiedAtConstruction()
        {
            var cb1Called = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var cb2Called = 0;

            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var options = new StateManagerOptions
            {
                PersistentStorage = storage,
                OnStorageFailure = _ =>
                {
                    cb1Called.TrySetResult(true);
                    return Task.CompletedTask;
                }
            };

            using var m1 = new StateManagerSync<StateManagerMetadata>(
                options, NullLoggerFactory.Instance, new Meter("copy_1"), "copy_1", GlobalMemoryManager.Instance);

            // Mutate shared options before constructing m2.
            options.OnStorageFailure = _ =>
            {
                Interlocked.Increment(ref cb2Called);
                return Task.CompletedTask;
            };
            using var m2 = new StateManagerSync<StateManagerMetadata>(
                options, NullLoggerFactory.Instance, new Meter("copy_2"), "copy_2", GlobalMemoryManager.Instance);

            m1.FailStorage(new InvalidOperationException("boom"));

            Assert.True(await cb1Called.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(0, Volatile.Read(ref cb2Called));
        }

        [Fact]
        public async Task EngineAndUserStorageFailureCallbacksBothFireWithExceptionIsolation()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var engineCalled = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            var userCalled = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);

            var options = new StateManagerOptions
            {
                PersistentStorage = storage,
                OnStorageFailure = ex =>
                {
                    userCalled.TrySetResult(ex);
                    return Task.FromException(new InvalidOperationException("user callback threw"));
                }
            };

            using var manager = new StateManagerSync<StateManagerMetadata>(
                options,
                NullLoggerFactory.Instance,
                new Meter("isolated_cb"),
                "isolated_cb",
                GlobalMemoryManager.Instance,
                engineStorageFailureHandler: ex =>
                {
                    engineCalled.TrySetResult(ex);
                    return Task.FromException(new InvalidOperationException("engine callback threw"));
                });

            var error = new SpillCapacityException("MaxRecordBytes", 2048, 512);
            manager.FailStorage(error);

            Assert.Same(error, await engineCalled.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(error, await userCalled.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        }

        [Fact]
        public async Task FailStorageFaultsSubsequentlyCreatedClientsAndAbortsCheckpoint()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_fail_late_{Guid.NewGuid():N}");
            try
            {
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir }
                    },
                    NullLoggerFactory.Instance,
                    new Meter("fail_late_client"),
                    "fail_late_client",
                    GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                manager.FailStorage(new SpillCapacityException("MaxRecordBytes", 2048, 512));

                await Assert.ThrowsAnyAsync<Exception>(() => manager.WaitForCommitsAsync());

                var lateClient = await manager.CreateClientAsync<ByteArrayPage, EmptyMetadata>(
                    "late_client",
                    new StateClientOptions<ByteArrayPage> { ValueSerializer = new ByteArrayPageSerializer() },
                    GlobalMemoryManager.Instance);

                await Assert.ThrowsAsync<InvalidOperationException>(() => lateClient.Commit().AsTask());
                await Assert.ThrowsAnyAsync<Exception>(() => manager.CheckpointAsync().AsTask());
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task PermanentBackendFailureClosesAdmissionAndDeliversTerminalFailure(bool failFlush)
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter($"backend_failure_{failFlush}");
            var factory = new FailingBackendFileCacheFactory(failFlush);
            var callback = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            int callbacks = 0;
            using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
            {
                PersistentStorage = storage,
                FileCacheFactory = factory,
                CachePageCount = 100,
                OnStorageFailure = error =>
                {
                    Interlocked.Increment(ref callbacks);
                    callback.TrySetResult(error);
                    return Task.CompletedTask;
                }
            }, NullLoggerFactory.Instance, meter, "backend_failure", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            await manager.CacheTable.StopCleanupTask();
            var client = await manager.CreateClientAsync<TestPage, TestMetadata>("client",
                new StateClientOptions<TestPage> { ValueSerializer = new TestPageSerializer() }, GlobalMemoryManager.Instance);
            var sync = (SyncStateClient<TestPage, TestMetadata>)client;
            var key = client.GetNewPageId();
            client.AddOrUpdate(key, new TestPage(17));
            Assert.True(manager.TryPeekCacheEntry(key, out var entry));
            var victims = new List<(S3FifoCacheEntry, long)> { (entry!, entry!.Version) };

            int handled = -1;
            var thrown = await Record.ExceptionAsync(async () => { handled = await sync.Evict(victims, false); });

            Assert.True(manager.IsEvictionAdmissionClosed,
                $"Backend {(failFlush ? "flush" : "write")} failed with {thrown?.GetType().Name}, but eviction admission remained open.");
            Assert.Null(thrown);
            Assert.Equal(0, handled);
            Assert.Same(factory.Cache.Failure, manager.StorageFailure);
            Assert.Same(factory.Cache.Failure, await callback.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(manager.TryPeekCacheEntry(key, out _));
            await Assert.ThrowsAsync<InvalidOperationException>(() => client.Commit().AsTask());

            Assert.Equal(0, await sync.Evict(victims, false));
            Assert.Equal(1, callbacks);
            Assert.Equal(1, factory.Cache.Writes);
            Assert.Equal(failFlush ? 1 : 0, factory.Cache.Flushes);
        }

        [Fact]
        public async Task StorageFailureDuringCommitPreparationFailsTheCommitInsteadOfTrippingCapture()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_failcommit_{Guid.NewGuid():N}");
            try
            {
                var options = new StateManagerOptions
                {
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir },
                    BackgroundCommit = true
                };
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter("failcommit_test"), "failcommit", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var serializer = new GatedCheckpointSerializer();
                var client = await manager.CreateClientAsync<ByteArrayPage, EmptyMetadata>(
                    "c1", new StateClientOptions<ByteArrayPage> { ValueSerializer = serializer }, GlobalMemoryManager.Instance);
                var sync = (SyncStateClient<ByteArrayPage, EmptyMetadata>)client;
                var key = client.GetNewPageId();
                client.AddOrUpdate(key, new ByteArrayPage(new byte[] { 1 }));

                var commit = client.Commit().AsTask();
                await serializer.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                var failure = new SpillCapacityException("MaxRecordBytes", 1024, 512);
                manager.FailStorage(failure);
                serializer.Gate.SetResult();

                var thrown = await Record.ExceptionAsync(async () =>
                {
                    await commit.WaitAsync(TimeSpan.FromSeconds(10));
                    await sync.WaitForCommitAsync().WaitAsync(TimeSpan.FromSeconds(10));
                });
                Assert.Same(failure, thrown);
                Assert.True(sync.HasCommitFault);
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
        public async Task StorageFailureDuringCommitPreparationAbortsBeforeCapture()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_failprepare_{Guid.NewGuid():N}");
            try
            {
                var options = new StateManagerOptions
                {
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir },
                    BackgroundCommit = true
                };
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter("failprepare_test"), "failprepare", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var serializer = new GatedCheckpointSerializer();
                var client = await manager.CreateClientAsync<ByteArrayPage, EmptyMetadata>(
                    "c1", new StateClientOptions<ByteArrayPage> { ValueSerializer = serializer }, GlobalMemoryManager.Instance);
                var sync = (SyncStateClient<ByteArrayPage, EmptyMetadata>)client;
                var key = client.GetNewPageId();
                client.AddOrUpdate(key, new ByteArrayPage(new byte[] { 1 }));

                var commit = client.Commit().AsTask();
                await serializer.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                var failure = new SpillCapacityException("MaxRecordBytes", 1024, 512);
                manager.FailStorage(failure);
                serializer.Gate.SetResult();

                // Commit itself fails before Capture so no snapshot is captured and no walk starts.
                var thrown = await Assert.ThrowsAnyAsync<Exception>(() => commit.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Same(failure, thrown);
                Assert.True(sync.WaitForCommitAsync().IsCompletedSuccessfully);
                Assert.Equal(1, sync.ModifiedCountForTests);
                Assert.True(sync.HasCommitFault);
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        private sealed class GatedRecoveryStateClient : StateClient
        {
            private Exception? _fault;
            internal bool GateClear;
            internal Exception? ResetFailure;
            internal readonly TaskCompletionSource ClearEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            internal readonly ManualResetEventSlim ClearGate = new(false);

            public GatedRecoveryStateClient(long metadataId = 2) => MetadataId = metadataId;
            public override long MetadataId { get; }
            internal override bool HasCommitFault => Volatile.Read(ref _fault) != null;
            internal override Exception? CommitFault => Volatile.Read(ref _fault);

            internal override void MarkCommitFault(Exception error)
            {
                Interlocked.CompareExchange(ref _fault, error, null);
            }

            internal override void ClearCommitFault()
            {
                ClearEntered.TrySetResult();
                if (GateClear && !ClearGate.Wait(TimeSpan.FromSeconds(15)))
                {
                    throw new TimeoutException("Timed out waiting to release recovery fault clearing.");
                }
                Volatile.Write(ref _fault, null);
            }

            public override ValueTask Reset(bool clearMetadata) =>
                ResetFailure == null ? ValueTask.CompletedTask : ValueTask.FromException(ResetFailure);

            public override void Dispose() => ClearGate.Dispose();
        }

        [Fact]
        public async Task FailedLaterResetRetainsEarlierClientsFault()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("partial_recovery_faults");
            using var manager = new StateManagerSync<StateManagerMetadata>(
                new StateManagerOptions { PersistentStorage = storage },
                NullLoggerFactory.Instance, meter, "partial_recovery_faults", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            await manager.CacheTable.StopCleanupTask();

            var earlier = new GatedRecoveryStateClient(2);
            var resetFailure = new IOException("Second client recovery reset failed.");
            var later = new GatedRecoveryStateClient(3) { ResetFailure = resetFailure };
            var registry = (Dictionary<string, StateClient>)typeof(StateManagerSync)
                .GetField("_stateClients", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;
            registry.Add("earlier", earlier);
            registry.Add("later", later);

            var oldFailure = new IOException("Original storage failure.");
            manager.FailStorage(oldFailure);

            Assert.Same(resetFailure, await Assert.ThrowsAsync<IOException>(() => manager.InitializeAsync()));
            Assert.True(manager.IsEvictionAdmissionClosed);
            Assert.Same(oldFailure, manager.StorageFailure);
            Assert.Same(oldFailure, earlier.CommitFault);
            Assert.Same(oldFailure, later.CommitFault);
        }

        [Fact]
        public async Task NewFailureDuringRecoveryFaultClearingKeepsAdmissionClosedAndClientsFaulted()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("recovery_epoch_race");
            using var manager = new StateManagerSync<StateManagerMetadata>(
                new StateManagerOptions { PersistentStorage = storage },
                NullLoggerFactory.Instance, meter, "recovery_epoch_race", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            await manager.CacheTable.StopCleanupTask();

            var client = new GatedRecoveryStateClient { GateClear = true };
            var registry = (Dictionary<string, StateClient>)typeof(StateManagerSync)
                .GetField("_stateClients", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;
            registry.Add("gated", client);
            manager.FailStorage(new IOException("Old failure being recovered."));

            var recovery = Task.Run(() => manager.InitializeAsync());
            try
            {
                await client.ClearEntered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                var newFailure = new IOException("New storage failure during recovery fault clearing.");
                manager.FailStorage(newFailure);
                Assert.Same(newFailure, manager.StorageFailure);

                client.ClearGate.Set();
                await recovery.WaitAsync(TimeSpan.FromSeconds(15));

                Assert.True(manager.IsEvictionAdmissionClosed);
                Assert.True(client.HasCommitFault);
                Assert.Same(newFailure, client.CommitFault);
            }
            finally
            {
                client.ClearGate.Set();
                await recovery.WaitAsync(TimeSpan.FromSeconds(15));
            }
        }

        private sealed class FailingFreeFileCache : IFileCache, IFileCacheFactory
        {
            public readonly IOException Failure = new IOException("Permanent deferred-free failure.");
            public int FreeCalls;
            public IFileCache Create(string name, IMemoryAllocator allocator) => this;
            public void Write(long key, SerializableObject value) => value.Serialize(new ArrayBufferWriter<byte>());
            public ValueTask<ReadOnlyMemory<byte>> Read(long key) => throw new NotSupportedException();
            public ValueTask<T> Read<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject => throw new NotSupportedException();
            public void Free(in long key)
            {
                FreeCalls++;
                throw Failure;
            }
            public void FreeAll(IEnumerable<long> keys) { }
            public void Flush() { }
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
        }

        [Fact]
        public async Task DeferredFreeFailureDuringEvictionCleanupClosesAdmission()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("deferred_free_failure");
            var fileCache = new FailingFreeFileCache();
            using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
            {
                PersistentStorage = storage,
                FileCacheFactory = fileCache,
                CachePageCount = 100
            }, NullLoggerFactory.Instance, meter, "deferred_free_failure", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            await manager.CacheTable.StopCleanupTask();

            var client = await manager.CreateClientAsync<TestPage, TestMetadata>("client",
                new StateClientOptions<TestPage> { ValueSerializer = new TestPageSerializer() }, GlobalMemoryManager.Instance);
            var sync = (SyncStateClient<TestPage, TestMetadata>)client;
            var key = client.GetNewPageId();
            var page = new TestPage(1);
            client.AddOrUpdate(key, page);
            Assert.True(manager.TryPeekCacheEntry(key, out var entry));
            var oldVictim = new List<(S3FifoCacheEntry, long)> { (entry!, entry!.Version) };
            Assert.Equal(1, await sync.Evict(oldVictim, isCleanup: false));
            Assert.True(sync.HasSpillVersionForTests(key));

            // Update after victim selection queues the stale spill release.
            page.Value = 2;
            client.AddOrUpdate(key, page);
            Assert.False(sync.HasSpillVersionForTests(key));

            // Cleanup pass drains the queued Free and routes failure to FailStorage without dropping the queued release.
            var thrown = await Record.ExceptionAsync(() => sync.Evict(oldVictim, isCleanup: true));
            Assert.Equal(1, fileCache.FreeCalls);
            Assert.True(manager.IsEvictionAdmissionClosed);
            Assert.Same(fileCache.Failure, manager.StorageFailure);
            Assert.Null(thrown);

            // Failed release remains queued for retry on the next drain.
            Assert.Same(fileCache.Failure, Assert.Throws<IOException>(() => sync.SpillTreeForTests.OnEvictionPassEnded(wroteAny: false)));
            Assert.Equal(2, fileCache.FreeCalls);
        }

        private sealed class ThrowingSpillStoreFailedFileCache : IFileCache, IFileCacheFactory
        {
            public readonly Exception RootCause;
            public ThrowingSpillStoreFailedFileCache(Exception rootCause) => RootCause = rootCause;
            public IFileCache Create(string name, IMemoryAllocator allocator) => this;
            public void Write(long key, SerializableObject value) => throw new SpillStoreFailedException(RootCause);
            public ValueTask<ReadOnlyMemory<byte>> Read(long key) => throw new NotSupportedException();
            public ValueTask<T> Read<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject => throw new NotSupportedException();
            public void Free(in long key) { }
            public void FreeAll(IEnumerable<long> keys) { }
            public void Flush() { }
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
        }

        [Fact]
        public async Task SpillStoreFailedExceptionUnwrapsInnerFailure()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("spill_failed_unwrap");
            var rootCause = new IOException("Underlying spill store fault.");
            var fileCache = new ThrowingSpillStoreFailedFileCache(rootCause);
            using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
            {
                PersistentStorage = storage,
                FileCacheFactory = fileCache,
                CachePageCount = 100
            }, NullLoggerFactory.Instance, meter, "spill_failed_unwrap", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            await manager.CacheTable.StopCleanupTask();

            var client = await manager.CreateClientAsync<TestPage, TestMetadata>("client",
                new StateClientOptions<TestPage> { ValueSerializer = new TestPageSerializer() }, GlobalMemoryManager.Instance);
            var sync = (SyncStateClient<TestPage, TestMetadata>)client;
            var key = client.GetNewPageId();
            client.AddOrUpdate(key, new TestPage(42));
            Assert.True(manager.TryPeekCacheEntry(key, out var entry));

            var handled = await sync.Evict(new List<(S3FifoCacheEntry, long)> { (entry!, entry!.Version) }, isCleanup: false);
            Assert.Equal(0, handled);
            Assert.True(manager.IsEvictionAdmissionClosed);
            Assert.Same(rootCause, manager.StorageFailure);
        }
    }
}
