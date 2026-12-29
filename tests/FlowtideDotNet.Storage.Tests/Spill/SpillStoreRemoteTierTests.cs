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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Text.Json;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillStoreRemoteTierTests
    {
        private sealed class FaultingMemoryProvider : MemoryFileProvider, IReservoirStorageProvider
        {
            public bool FailInitialize { get; set; }
            public bool FailWrites { get; set; }
            public bool FailDeletes { get; set; }
            public bool FailDeleteStreamVersion { get; set; }
            public bool FailReads { get; set; }
            public bool ThrowNotFoundOnDelete { get; set; }
            public bool ThrowDirectoryNotFoundOnDelete { get; set; }
            public Func<ulong, CancellationToken, Task>? OnBeforeDeleteAsync { get; set; }
            public int InitCallCount => Volatile.Read(ref _initCallCount);
            public int InitFailureCount => Volatile.Read(ref _initFailureCount);
            public int WriteCallCount => Volatile.Read(ref _writeCallCount);
            public int WriteFailureCount => Volatile.Read(ref _writeFailureCount);
            public int DeleteCallCount => Volatile.Read(ref _deleteCallCount);
            public int DeleteFailureCount => Volatile.Read(ref _deleteFailureCount);
            public int DeleteStreamVersionCallCount => Volatile.Read(ref _deleteStreamVersionCallCount);
            public int ListCallCount => Volatile.Read(ref _listCallCount);
            public ConcurrentQueue<ulong> DeletedFileIds { get; } = new();
            public ConcurrentQueue<ulong> WrittenFileIds { get; } = new();

            private int _initCallCount;
            private int _initFailureCount;
            private int _writeCallCount;
            private int _writeFailureCount;
            private int _deleteCallCount;
            private int _deleteFailureCount;
            private int _deleteStreamVersionCallCount;
            private int _listCallCount;

            public new Task InitializeAsync(StorageProviderContext providerContext, CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref _initCallCount);
                if (FailInitialize)
                {
                    Interlocked.Increment(ref _initFailureCount);
                    return Task.FromException(new IOException("Simulated provider init outage."));
                }
                return base.InitializeAsync(providerContext, cancellationToken);
            }

            public new Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref _writeCallCount);
                if (FailWrites)
                {
                    Interlocked.Increment(ref _writeFailureCount);
                    return Task.FromException(new IOException("Simulated provider upload failure."));
                }
                WrittenFileIds.Enqueue(fileId);
                return base.WriteDataFileAsync(fileId, crc64, size, isBundled, data, cancellationToken);
            }

            public new async Task DeleteDataFileAsync(ulong fileId, CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref _deleteCallCount);
                var hook = OnBeforeDeleteAsync;
                if (hook != null)
                {
                    await hook(fileId, cancellationToken).ConfigureAwait(false);
                }
                if (ThrowNotFoundOnDelete)
                {
                    throw new FileNotFoundException("Blob already gone.");
                }
                if (ThrowDirectoryNotFoundOnDelete)
                {
                    throw new DirectoryNotFoundException("Run folder already gone.");
                }
                if (FailDeletes)
                {
                    Interlocked.Increment(ref _deleteFailureCount);
                    throw new IOException("Simulated provider delete failure.");
                }
                DeletedFileIds.Enqueue(fileId);
                await base.DeleteDataFileAsync(fileId, cancellationToken).ConfigureAwait(false);
            }

            public new Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref _deleteStreamVersionCallCount);
                if (FailDeleteStreamVersion)
                {
                    return Task.FromException(new IOException("Simulated DeleteStreamVersion failure."));
                }
                return base.DeleteStreamVersionAsync(streamName, streamVersion, cancellationToken);
            }

            public new Task<IEnumerable<ulong>> GetStoredDataFileIdsAsync(CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref _listCallCount);
                return base.GetStoredDataFileIdsAsync(cancellationToken);
            }

            public new Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken cancellationToken = default)
            {
                if (FailReads)
                {
                    return Task.FromException<PipeReader>(new IOException("Simulated compaction read failure."));
                }
                return base.ReadDataFileAsync(fileId, fileSize, cancellationToken);
            }
        }

        private sealed class TrackingLocalDiskWrapper : IReservoirStorageProvider
        {
            private readonly LocalDiskProvider _inner;
            public ConcurrentQueue<ulong> LiveDeleteCalls { get; } = new();
            public ConcurrentQueue<ulong> UploadedFileIds { get; } = new();
            public ConcurrentQueue<string> DeletedVersions { get; } = new();
            public int InitCount => Volatile.Read(ref _initCount);
            public int InitFailureCount => Volatile.Read(ref _initFailureCount);
            private int _initCount;
            private int _initFailureCount;
            public bool FailInitialize { get; set; }

            public TrackingLocalDiskWrapper(LocalDiskProvider inner) => _inner = inner;
            internal string BackendHint => Path.GetFullPath(_inner.DataDirectoryRoot);
            public bool SupportsFileListing => _inner.SupportsFileListing;
            public Task<PipeReader?> ReadStreamsMetadataFileAsync(string streamName, CancellationToken ct = default) => _inner.ReadStreamsMetadataFileAsync(streamName, ct);
            public Task WriteStreamsMetadataFileAsync(string streamName, PipeReader data, CancellationToken ct = default) => _inner.WriteStreamsMetadataFileAsync(streamName, data, ct);
            public Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken ct = default)
            {
                DeletedVersions.Enqueue(streamVersion);
                return _inner.DeleteStreamVersionAsync(streamName, streamVersion, ct);
            }
            public Task InitializeAsync(StorageProviderContext providerContext, CancellationToken ct = default)
            {
                Interlocked.Increment(ref _initCount);
                if (FailInitialize)
                {
                    Interlocked.Increment(ref _initFailureCount);
                    return Task.FromException(new IOException("Injected LocalDisk init failure."));
                }
                return _inner.InitializeAsync(providerContext, ct);
            }
            public Task<IEnumerable<ulong>> ListDataFilesAboveVersionAsync(ulong minVersion, CancellationToken ct = default) => _inner.ListDataFilesAboveVersionAsync(minVersion, ct);
            public Task<PipeReader?> ReadCheckpointRegistryFileAsync(CancellationToken ct = default) => _inner.ReadCheckpointRegistryFileAsync(ct);
            public Task WriteCheckpointRegistryFile(PipeReader data, CancellationToken ct = default) => _inner.WriteCheckpointRegistryFile(data, ct);
            public Task<IEnumerable<ulong>> GetStoredDataFileIdsAsync(CancellationToken ct = default) => _inner.GetStoredDataFileIdsAsync(ct);
            public Task<PipeReader> ReadCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken ct = default) => _inner.ReadCheckpointFileAsync(checkpointVersion, ct);
            public Task WriteCheckpointFileAsync(CheckpointId checkpointVersion, PipeReader data, CancellationToken ct = default) => _inner.WriteCheckpointFileAsync(checkpointVersion, data, ct);
            public Task DeleteCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken ct = default) => _inner.DeleteCheckpointFileAsync(checkpointVersion, ct);
            public Task<IEnumerable<CheckpointId>> ListCheckpointFilesAsync(CancellationToken ct = default) => _inner.ListCheckpointFilesAsync(ct);
            public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken ct = default)
            {
                UploadedFileIds.Enqueue(fileId);
                return _inner.WriteDataFileAsync(fileId, crc64, size, isBundled, data, ct);
            }
            public Task DeleteDataFileAsync(ulong fileId, CancellationToken ct = default)
            {
                LiveDeleteCalls.Enqueue(fileId);
                return _inner.DeleteDataFileAsync(fileId, ct);
            }
            public Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken ct = default) => _inner.ReadDataFileAsync(fileId, fileSize, ct);
            public ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken ct = default) where T : ICacheObject => _inner.ReadAsync(fileId, offset, length, crc32, stateSerializer, ct);
            public ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken ct = default) => _inner.GetMemoryAsync(fileId, offset, length, crc32, ct);
            public void Dispose() => _inner.Dispose();
        }

        private sealed class NonRangeWrappedMemoryProvider : IReservoirStorageProvider
        {
            private readonly MemoryFileProvider _inner;
            private readonly bool _supportsFileListing;
            public bool FailDeletes { get; set; }
            public int WriteCalls => Volatile.Read(ref _writeCalls);
            private int _writeCalls;

            public NonRangeWrappedMemoryProvider(MemoryFileProvider inner, bool supportsFileListing)
            {
                _inner = inner;
                _supportsFileListing = supportsFileListing;
            }

            public bool SupportsFileListing => _supportsFileListing;
            public Task<PipeReader?> ReadStreamsMetadataFileAsync(string streamName, CancellationToken ct = default) => _inner.ReadStreamsMetadataFileAsync(streamName, ct);
            public Task WriteStreamsMetadataFileAsync(string streamName, PipeReader data, CancellationToken ct = default) => _inner.WriteStreamsMetadataFileAsync(streamName, data, ct);
            public Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken ct = default) => _inner.DeleteStreamVersionAsync(streamName, streamVersion, ct);
            public Task InitializeAsync(StorageProviderContext providerContext, CancellationToken ct = default) => _inner.InitializeAsync(providerContext, ct);
            public Task<IEnumerable<ulong>> ListDataFilesAboveVersionAsync(ulong minVersion, CancellationToken ct = default) => _inner.ListDataFilesAboveVersionAsync(minVersion, ct);
            public Task<PipeReader?> ReadCheckpointRegistryFileAsync(CancellationToken ct = default) => _inner.ReadCheckpointRegistryFileAsync(ct);
            public Task WriteCheckpointRegistryFile(PipeReader data, CancellationToken ct = default) => _inner.WriteCheckpointRegistryFile(data, ct);
            public Task<IEnumerable<ulong>> GetStoredDataFileIdsAsync(CancellationToken ct = default) => _inner.GetStoredDataFileIdsAsync(ct);
            public Task<PipeReader> ReadCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken ct = default) => _inner.ReadCheckpointFileAsync(checkpointVersion, ct);
            public Task WriteCheckpointFileAsync(CheckpointId checkpointVersion, PipeReader data, CancellationToken ct = default) => _inner.WriteCheckpointFileAsync(checkpointVersion, data, ct);
            public Task DeleteCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken ct = default) => _inner.DeleteCheckpointFileAsync(checkpointVersion, ct);
            public Task<IEnumerable<CheckpointId>> ListCheckpointFilesAsync(CancellationToken ct = default) => _inner.ListCheckpointFilesAsync(ct);
            public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken ct = default)
            {
                Interlocked.Increment(ref _writeCalls);
                return _inner.WriteDataFileAsync(fileId, crc64, size, isBundled, data, ct);
            }
            public Task DeleteDataFileAsync(ulong fileId, CancellationToken ct = default)
            {
                if (FailDeletes)
                {
                    return Task.FromException(new IOException("Simulated wrapped delete failure."));
                }
                return _inner.DeleteDataFileAsync(fileId, ct);
            }
            public Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken ct = default) => _inner.ReadDataFileAsync(fileId, fileSize, ct);
            public ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken ct = default) where T : ICacheObject => _inner.ReadAsync(fileId, offset, length, crc32, stateSerializer, ct);
            public ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken ct = default) => _inner.GetMemoryAsync(fileId, offset, length, crc32, ct);
            public void Dispose() { }
        }

        private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!predicate() && DateTime.UtcNow < deadline)
            {
                await Task.Delay(5);
            }
            Assert.True(predicate(), $"Condition did not become true within {timeout}.");
        }

        [Fact]
        public async Task FailedRecoveryRestart_KeepsRemoteInitializationRetryableAndNextRecoveryReopensAdmission()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_failed_restart");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            using var provider = new FaultingMemoryProvider { FailInitialize = true };

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                await store.InitializeRemoteAsync(throwOnProviderFailure: false);
                Assert.False(store.RemoteTier!.IsInitialized);

                // One recovery attempt fails inside the restart critical section. While admission is closed inside
                // recovery, non-fatal InitializeRemoteAsync must defer cleanly without invoking the provider.
                int initBeforeRecoveryHook = provider.InitCallCount;
                bool initDeferredDuringRecovery = false;
                store.OnAfterRecoveryEnteredCriticalSectionForTests = () =>
                {
                    store.InitializeRemoteAsync(throwOnProviderFailure: false).GetAwaiter().GetResult();
                    Assert.Equal(initBeforeRecoveryHook, provider.InitCallCount);
                    initDeferredDuringRecovery = true;
                    throw new IOException("Injected restart failure.");
                };
                Assert.Throws<IOException>(() => store.ResetAfterRecovery());
                Assert.True(initDeferredDuringRecovery);
                Assert.Equal(initBeforeRecoveryHook, provider.InitCallCount);
                store.OnAfterRecoveryEnteredCriticalSectionForTests = null;

                // After the failed restart reopens admission, retrying non-fatal remote init must reach the provider again.
                int initBeforeRetry = provider.InitCallCount;
                await store.InitializeRemoteAsync(throwOnProviderFailure: false).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(provider.InitCallCount > initBeforeRetry);

                store.ResetAfterRecovery();
                Assert.Null(store.TerminalFailure);

                provider.FailInitialize = false;
                await store.InitializeRemoteAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(store.RemoteTier.IsInitialized);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task SoftOffload_ResumesAfterTransientUploadOutageWithoutRecovery()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_upload_outage");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new FaultingMemoryProvider { FailWrites = true };

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                LocalOffloadTargetBytes = 128 * 1024,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 256 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                var expected = new Dictionary<long, byte[]>();
                for (long k = 1; k <= 4; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 64 * 1024);
                    expected[k] = p;
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                }
                await store.FlushAllAsync();

                // A short outage: the worker sees at least MaxConsecutiveFailures (3) actual upload failures.
                await WaitUntilAsync(() => provider.WriteFailureCount >= 3, TimeSpan.FromSeconds(10));
                provider.FailWrites = false;

                // More local spill past the soft target once the provider is healthy again.
                for (long k = 5; k <= 8; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 64 * 1024);
                    expected[k] = p;
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                }
                await store.FlushAllAsync();

                // Soft offload resumes without needing a recovery epoch to reset the failure counter.
                await WaitUntilAsync(() => store.RemoteTier!.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);

                foreach (var (k, data) in expected)
                {
                    Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task CappedRemote_RecordLargerThanBlobTargetIntoNonEmptyTier_IsOffloaded()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_capped_oversized");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                LocalOffloadTargetBytes = 128 * 1024,
                MaxRemoteBytes = 64L * 1024 * 1024,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 256 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                var expected = new Dictionary<long, byte[]>();
                for (long k = 1; k <= 4; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 64 * 1024);
                    expected[k] = p;
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                }
                await store.FlushAllAsync();

                await WaitUntilAsync(() => store.LocalInUseBytes == 0 && store.RemoteTier!.Directory.AllocatedBytes > 0, TimeSpan.FromSeconds(10));

                var big = SpillStoreTestHelpers.MakeKeyStampedPayload(100, 1, 600 * 1024);
                expected[100] = big;
                tree.Write(100, 1, new SerializableObject(new SpillTestPayload(big), serializer));
                await store.FlushAllAsync();

                await WaitUntilAsync(() => store.LocalInUseBytes == 0, TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);

                foreach (var (k, data) in expected)
                {
                    Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyOffload_StaleCompactionCooldownAfterOutageRecovers_WaitsAndCompactsInsteadOfFailing()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_stale_compaction_cooldown");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();
            int payloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;
            int targetBytes = 512 * 1024;

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                MaxLocalDiskBytes = 4 * 1024 * 1024,
                LocalOffloadTargetBytes = 4 * 1024 * 1024,
                MaxRemoteBytes = 4 * targetBytes,
                RemoteBlobTargetBytesForTests = targetBytes,
                DisableProactiveRemoteOffloadForTests = true,
                RemoteMaxConsecutiveFailuresForTests = 3,
                RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();

                // Fill remote to its 1536 KiB ordinary ceiling (which also meets the 75% proactive compaction threshold).
                for (int b = 0; b < 3; b++)
                {
                    for (int j = 1; j <= 8; j++)
                    {
                        long k = b * 8 + j;
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                    }
                    await store.FlushAllAsync();
                    Assert.Equal(RemoteWorkPassOutcome.Progressed,
                        await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                }
                Assert.Equal(3 * targetBytes, store.RemoteTier!.Directory.AllocatedBytes);

                // Pre-fill all 8 usable local tiles (MaxLocalDiskBytes = 4 MiB = 16 tiles: 8 emergency reserve + 8 usable)
                // so a single subsequent flush triggers emergency hard cap immediately without racing the cooldown window.
                int tileBatchPayloadLen = 60 * 1024;
                for (int batch = 0; batch < 8; batch++)
                {
                    for (int j = 0; j < 4; j++)
                    {
                        long k = 100 + batch * 4 + j;
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, tileBatchPayloadLen)), serializer));
                    }
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }

                int compactionFailures = 0;
                int failBudget = 7;
                long observedCooldownDeadline = 0;
                var cooldownWaitEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var holdWorkerInCooldown = new ManualResetEventSlim(initialState: false);
                store.RemoteTier.OnBeforeCompactionUploadForTests = (_, _) =>
                {
                    if (Interlocked.Increment(ref compactionFailures) <= failBudget)
                    {
                        return ValueTask.FromException(new IOException("Transient compaction outage."));
                    }
                    return ValueTask.CompletedTask;
                };
                store.RemoteTier.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    long deadline = store.RemoteTier.NextCompactionAttemptTickMsForTests;
                    if (Volatile.Read(ref compactionFailures) >= failBudget && sleepMs > 0 &&
                        deadline > Environment.TickCount64 &&
                        cooldownWaitEntered.TrySetResult())
                    {
                        Volatile.Write(ref observedCooldownDeadline, deadline);
                        // Hold the worker deterministically until emergency admission is active, while cooldown is still pending.
                        holdWorkerInCooldown.Wait(TimeSpan.FromSeconds(15));
                    }
                };

                try
                {
                    // Free 5 of 8 records in each blob so liveBytes < 50% of allocatedBytes and proactive compaction fires.
                    for (int b = 0; b < 3; b++)
                    {
                        for (int j = 1; j <= 5; j++)
                        {
                            tree.Free(b * 8 + j);
                        }
                    }

                    // Wait deterministically until the worker enters timed sleep on the 800 ms compaction cooldown.
                    await cooldownWaitEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.True(Volatile.Read(ref observedCooldownDeadline) > 0);
                    store.RemoteTier.OnBeforeCompactionUploadForTests = null;
                    store.RemoteTier.OnBeforeWorkerWaitForTests = null;

                    // Drive the 9th batch to trigger local hard cap while the worker is held in the stale cooldown window.
                    for (int j = 0; j < 4; j++)
                    {
                        long k = 100 + 8 * 4 + j;
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, tileBatchPayloadLen)), serializer));
                    }
                    var emergencyFlushTask = store.FlushAllAsync();
                    await WaitUntilAsync(() => store.RemoteTier.HasActiveEmergencyRequestForTests, TimeSpan.FromSeconds(5));
                    // Re-anchor the pending cooldown relative to current time so scheduler pauses cannot expire it before release.
                    store.RemoteTier.SetNextCompactionAttemptTickMsForTests(Environment.TickCount64 + 150);
                    Assert.True(store.RemoteTier.NextCompactionAttemptTickMsForTests > Environment.TickCount64);
                    holdWorkerInCooldown.Set();

                    await emergencyFlushTask.WaitAsync(TimeSpan.FromSeconds(10));
                }
                finally
                {
                    holdWorkerInCooldown.Set();
                }

                Assert.Null(store.TerminalFailure);
                Assert.True(store.RemoteTier.CompactionBlobsTotal > 0);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyOffload_CompactionCooldownExpiresDuringOffloadPass_DoesNotStallWorker()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_cooldown_during_pass");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();
            var innerTransport = new InMemoryFaultRawFileTransport(4096);
            var transport = new InterceptingRawFileTransport(innerTransport);
            int payloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;
            int targetBytes = 512 * 1024;

            // MaxRemoteBytes = 1536 KiB, target = 512 KiB -> ordinaryCeiling = 1024 KiB.
            // MaxLocalDiskBytes = 3 MiB = 12 tiles (8 emergency reserve + 4 usable).
            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                MaxLocalDiskBytes = 3 * 1024 * 1024,
                LocalOffloadTargetBytes = 3 * 1024 * 1024,
                MaxRemoteBytes = 3 * targetBytes,
                RemoteBlobTargetBytesForTests = targetBytes,
                DisableProactiveRemoteOffloadForTests = true,
                RemoteMaxConsecutiveFailuresForTests = 6,
                RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
            }, spillFilePath: null, transportOverride: transport))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();

                // Offload 704 KiB (11 x 64 KiB) leaving 320 KiB ordinary headroom (> 256 KiB tile-0 size, < 350 KiB Run).
                for (long k = 1; k <= 8; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                }
                await store.FlushAllAsync();
                Assert.Equal(RemoteWorkPassOutcome.Progressed,
                    await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));

                for (long k = 9; k <= 11; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                }
                await store.FlushAllAsync();
                Assert.Equal(RemoteWorkPassOutcome.Progressed,
                    await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));

                Assert.Equal(320 * 1024, store.RemoteTier!.Directory.GetRemainingOrdinaryHeadroomBytes());

                // Make the first remote blob sparse so compaction can free space for 350 KiB Run victims.
                for (long k = 1; k <= 6; k++)
                {
                    tree.Free(k);
                }

                // Fill all 4 usable local tiles with two 350 KiB Run records (2 tiles each, each > 320 KiB remaining headroom).
                for (long k = 10; k < 12; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 350 * 1024)), serializer));
                    await store.FlushAllAsync();
                }

                // Fail 4 emergency compactions (4th failure sets 160 ms cooldown with maxConsecutive=6). When the worker enters
                // its timed cooldown wait with all retired deletes drained, arm the read hold and wake the worker mid-cooldown
                // so the offload pass holds until TickCount64 strictly passes the cooldown deadline.
                int compactionAttempts = 0;
                int armedOnce = 0;
                int delayArmed = 0;
                long cooldownDeadline = 0;
                var delayedReadHit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.RemoteTier.OnBeforeCompactionUploadForTests = (_, _) =>
                {
                    if (Interlocked.Increment(ref compactionAttempts) <= 4)
                    {
                        return ValueTask.FromException(new IOException("Transient compaction failure."));
                    }
                    return ValueTask.CompletedTask;
                };

                store.RemoteTier.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    if (Volatile.Read(ref compactionAttempts) == 4 &&
                        store.RemoteTier.DeleteBlobsTotal >= 4 &&
                        sleepMs > 0)
                    {
                        long deadline = store.RemoteTier.NextCompactionAttemptTickMsForTests;
                        if (deadline > Environment.TickCount64 && Interlocked.Exchange(ref armedOnce, 1) == 0)
                        {
                            Volatile.Write(ref cooldownDeadline, deadline);
                            Interlocked.Exchange(ref delayArmed, 1);
                            store.RemoteTier.SignalWorker();
                        }
                    }
                };

                transport.BeforeReadHook = _ =>
                {
                    if (Interlocked.Exchange(ref delayArmed, 0) == 1)
                    {
                        delayedReadHit.TrySetResult();
                        long deadline = Volatile.Read(ref cooldownDeadline);
                        SpinWait.SpinUntil(() => Environment.TickCount64 >= deadline + 16, TimeSpan.FromSeconds(5));
                    }
                };

                // Drive hard cap -> must recover and complete promptly once cooldown elapses inside RunRemoteOffloadPassAsync.
                tree.Write(100, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(100, 1, 100 * 1024)), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));

                Assert.True(delayedReadHit.Task.IsCompleted);
                Assert.Null(store.TerminalFailure);
                Assert.True(store.RemoteTier.CompactionBlobsTotal > 0);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyOffload_SafetyNetBoundsWorkerWaitWhenPassReturnsNoDelay()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_emergency_safety_net");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            using var provider = new MemoryFileProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;

                // Wait for the worker to park idle once before closing admission so a startup iteration cannot race the hook.
                var idleParked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                remote.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    if (sleepMs == -1)
                    {
                        idleParked.TrySetResult();
                    }
                };
                remote.SignalWorker();
                await idleParked.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Temporarily close remote op admission (without setting IsRecovering) so RunRemoteOffloadPassAsync
                // returns StaleEpoch with sleepMs == -1 while an unfaulted emergency request is active.
                using var oldCts = remote.BeginRecoveryEpoch_UnderStoreLock();
                var observedSleep = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                remote.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    if (remote.HasActiveEmergencyRequestForTests)
                    {
                        observedSleep.TrySetResult(sleepMs);
                    }
                };

                try
                {
                    remote.RequestEmergencyOffloadAndCheckProgress(1, null, out _, out _);
                    int sleepMs = await observedSleep.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(50, sleepMs);
                }
                finally
                {
                    remote.OnBeforeWorkerWaitForTests = null;
                    remote.EndRecoveryEpoch_UnderStoreLock();
                    remote.ClearEmergencyRequestIfResolved();
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task SoftOffload_CompactionCooldownExpiresDuringOffloadPass_DoesNotParkIndefinitely()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_soft_cooldown_during_pass");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();
            var transport = new InterceptingRawFileTransport(new InMemoryFaultRawFileTransport(4096));
            int payloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;
            int targetBytes = 512 * 1024;

            // Soft mode has no 50 ms emergency safety net, so this test pins post-await cooldown recomputation directly.
            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                LocalOffloadTargetBytes = 128 * 1024,
                MaxRemoteBytes = 3 * targetBytes,
                RemoteBlobTargetBytesForTests = targetBytes,
                RemoteMaxConsecutiveFailuresForTests = 6
            }, spillFilePath: null, transportOverride: transport))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();

                // Seed remote with 704 KiB (leaving 320 KiB ordinary headroom) via soft offload and make the first blob sparse.
                for (long k = 1; k <= 8; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                }
                await store.FlushAllAsync();
                await WaitUntilAsync(() => store.LocalInUseBytes == 0 && store.RemoteTier!.Directory.AllocatedBytes == 8 * 64 * 1024, TimeSpan.FromSeconds(5));

                for (long k = 9; k <= 11; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                }
                await store.FlushAllAsync();
                await WaitUntilAsync(() => store.LocalInUseBytes == 0 && store.RemoteTier!.Directory.AllocatedBytes == 11 * 64 * 1024, TimeSpan.FromSeconds(5));
                Assert.Equal(320 * 1024, store.RemoteTier!.Directory.GetRemainingOrdinaryHeadroomBytes());

                for (long k = 1; k <= 6; k++)
                {
                    tree.Free(k);
                }

                int compactionAttempts = 0;
                int armedOnce = 0;
                int delayArmed = 0;
                long cooldownDeadline = 0;
                var delayedReadHit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.RemoteTier!.OnBeforeCompactionUploadForTests = (_, _) =>
                {
                    if (Interlocked.Increment(ref compactionAttempts) <= 4)
                    {
                        return ValueTask.FromException(new IOException("Transient soft compaction failure."));
                    }
                    return ValueTask.CompletedTask;
                };

                store.RemoteTier.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    if (Volatile.Read(ref compactionAttempts) == 4 &&
                        store.RemoteTier.DeleteBlobsTotal >= 4 &&
                        sleepMs > 0)
                    {
                        long deadline = store.RemoteTier.NextCompactionAttemptTickMsForTests;
                        if (deadline > Environment.TickCount64 && Interlocked.Exchange(ref armedOnce, 1) == 0)
                        {
                            Volatile.Write(ref cooldownDeadline, deadline);
                            Interlocked.Exchange(ref delayArmed, 1);
                            store.RemoteTier.SignalWorker();
                        }
                    }
                };

                transport.BeforeReadHook = _ =>
                {
                    if (Interlocked.Exchange(ref delayArmed, 0) == 1)
                    {
                        delayedReadHit.TrySetResult();
                        long deadline = Volatile.Read(ref cooldownDeadline);
                        SpinWait.SpinUntil(() => Environment.TickCount64 >= deadline + 16, TimeSpan.FromSeconds(5));
                    }
                };

                // Write one 350 KiB Run (> 320 KiB remaining headroom, > 128 KiB soft target) and flush once; no further signals occur.
                var runPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(50, 1, 350 * 1024);
                tree.Write(50, 1, new SerializableObject(new SpillTestPayload(runPayload), serializer));
                await store.FlushAllAsync();

                await WaitUntilAsync(() => store.LocalInUseBytes == 0, TimeSpan.FromSeconds(5));
                Assert.True(delayedReadHit.Task.IsCompleted);
                Assert.Null(store.TerminalFailure);
                Assert.True(store.RemoteTier.CompactionBlobsTotal > 0);
                Assert.Equal(runPayload, (await tree.ReadAsync(50, serializer)).Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task SoftOffload_PersistentLocalJournalFailure_BacksOffRetries()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"ft_spill_journal_backoff_{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);
            try
            {
                using var streamMem = new StreamMemoryManager("spill_remote_journal_backoff");
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new MemoryFileProvider();
                int payloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;
                int maxSleepMs = -1;

                using (var store = new SpillStore(alloc, new SpillStoreOptions
                {
                    LocalDirectory = tempDir,
                    RemoteStorageProvider = provider,
                    LocalOffloadTargetBytes = 128 * 1024,
                    RemoteBlobTargetBytesForTests = 512 * 1024
                }, spillFilePath: Path.Combine(tempDir, "spill.bin"), streamName: "journal_backoff", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    await store.InitializeRemoteAsync();
                    string journalPath = store.RemoteTier!.OwnJournalPathForTests!;

                    // A directory at the append-log path makes every pre-upload journal append fail.
                    Directory.CreateDirectory(journalPath + ".ids");
                    store.RemoteTier.OnBeforeWorkerWaitForTests = sleepMs =>
                    {
                        int observed;
                        do
                        {
                            observed = Volatile.Read(ref maxSleepMs);
                        }
                        while (sleepMs > observed && Interlocked.CompareExchange(ref maxSleepMs, sleepMs, observed) != observed);
                    };

                    for (long k = 1; k <= 8; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                    }
                    await store.FlushAllAsync();

                    // Remote upload failures back off to 800 ms; a persistent local journal fault must not retry faster forever.
                    await WaitUntilAsync(() => Volatile.Read(ref maxSleepMs) > 100, TimeSpan.FromSeconds(5));
                    Assert.Equal(0L, store.RemoteTier.OffloadBlobsTotal);
                    Assert.Equal(0L, store.RemoteTier.FailuresTotal);
                    Assert.Equal(0L, store.RemoteTier.DeleteBlobsTotal);
                    store.RemoteTier.OnBeforeWorkerWaitForTests = null;
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    Directory.Delete(tempDir, recursive: true);
                }
            }
        }

        [Fact]
        public async Task SoftOffload_PackedRunAndScatter_DrainsToHysteresisPrefersEphemeralAndSkipsStaging()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_soft_offload");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            var options = new SpillStoreOptions
            {
                LocalOffloadTargetBytes = 1024 * 1024, // 1 MiB soft target (4 tiles)
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 2 * 1024 * 1024
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var ephemeral = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                // Write StagingBuffer (2 tiles = 512 KiB), Committing (4 tiles = 1 MiB), Ephemeral Packed + Run + Scatter (~2.5 MiB).
                var stagingPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(1001, 1, 200 * 1024);
                staging.WriteDirect(1001, new SerializableObject(new SpillTestPayload(stagingPayload), serializer));
                var stagingPayload2 = SpillStoreTestHelpers.MakeKeyStampedPayload(1002, 1, 200 * 1024);
                staging.WriteDirect(1002, new SerializableObject(new SpillTestPayload(stagingPayload2), serializer));

                var commitPayloads = new Dictionary<long, byte[]>();
                for (long k = 1; k <= 4; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 200 * 1024);
                    commitPayloads[k] = p;
                    committing.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                }

                var ephPacked = new Dictionary<long, byte[]>();
                for (long k = 100; k < 104; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 200 * 1024);
                    ephPacked[k] = p;
                    ephemeral.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                }

                // Run record (~400 KiB > 256 KiB, <= 1 MiB) and Scatter record (~1.3 MiB > 1 MiB).
                var ephRun = SpillStoreTestHelpers.MakeKeyStampedPayload(200, 1, 400 * 1024);
                ephemeral.Write(200, 1, new SerializableObject(new SpillTestPayload(ephRun), serializer));
                var ephScatter = SpillStoreTestHelpers.MakeKeyStampedPayload(300, 1, 1300 * 1024);
                ephemeral.Write(300, 1, new SerializableObject(new SpillTestPayload(ephScatter), serializer));

                await store.FlushAllAsync();

                // Wait for proactive soft offload to drain local disk to or below the 85% hysteresis low-water (870 KiB).
                await WaitUntilAsync(() => store.RemoteTier!.OffloadBlobsTotal > 0 && store.LocalInUseBytes <= 1024L * 1024, TimeSpan.FromSeconds(10));

                // StagingBuffer must remain local under soft offload.
                Assert.True(staging.Table.TryGet(1001, out var stgEntry1));
                Assert.True(staging.Table.TryGet(1002, out var stgEntry2));
                Assert.NotEqual(SpillLocationKind.RemoteBlob, stgEntry1.LocationKind);
                Assert.NotEqual(SpillLocationKind.RemoteBlob, stgEntry2.LocationKind);

                // EphemeralTree entries (Packed, Run, Scatter) were prioritized for remote offload.
                int ephRemoteCount = 0;
                ephemeral.Table.ForEachEntry(e => { if (e.LocationKind == SpillLocationKind.RemoteBlob) ephRemoteCount++; });
                Assert.True(ephRemoteCount >= 4, $"Expected EphemeralTree Packed/Run/Scatter entries offloaded to remote; got {ephRemoteCount}.");

                // Read back every single record across all placement classes and record classes.
                Assert.Equal(stagingPayload, (await staging.ReadAndFreeDirectAsync(1001, serializer)).Data);
                Assert.Equal(stagingPayload2, (await staging.ReadAndFreeDirectAsync(1002, serializer)).Data);
                foreach (var (k, data) in commitPayloads)
                {
                    Assert.Equal(data, (await committing.ReadAsync(k, serializer)).Data);
                }
                foreach (var (k, data) in ephPacked)
                {
                    Assert.Equal(data, (await ephemeral.ReadAsync(k, serializer)).Data);
                }
                Assert.Equal(ephRun, (await ephemeral.ReadAsync(200, serializer)).Data);
                Assert.Equal(ephScatter, (await ephemeral.ReadAsync(300, serializer)).Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task HardCapRelief_PackedRunScatterAndDeclinableWriteScatter_SucceedsViaEmergencyOffload()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_hardcap_relief");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            // Tight 4 MiB local disk cap (16 tiles, 8 emergency reserve -> 8 usable tiles = 2 MiB) with proactive offload disabled.
            var options = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 4L * 1024 * 1024,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 2 * 1024 * 1024,
                DisableProactiveRemoteOffloadForTests = true,
                RemoteHardCapProgressTimeoutForTests = TimeSpan.FromSeconds(15)
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var expected = new Dictionary<long, byte[]>();

                // Fill local disk beyond 2 MiB usable cap with Packed + Run records -> background flusher triggers emergency offload.
                for (long k = 1; k <= 12; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 200 * 1024);
                    expected[k] = p;
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                }
                var runPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(50, 1, 450 * 1024);
                expected[50] = runPayload;
                tree.Write(50, 1, new SerializableObject(new SpillTestPayload(runPayload), serializer));
                await store.FlushAllAsync();
                Assert.True(store.RemoteTier!.OffloadBlobsTotal > 0);

                // Declinable foreground WriteScatter hitting tight local disk cap signals emergency offload without blocking, then retries and succeeds.
                var scatterPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(99, 1, 1200 * 1024);
                expected[99] = scatterPayload;
                bool wroteScatter = false;
                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (!wroteScatter && DateTime.UtcNow < deadline)
                {
                    try
                    {
                        store.Write(tree, 99, 1, new SerializableObject(new SpillTestPayload(scatterPayload), serializer), SpillPlacementClass.EphemeralTree, declinable: true);
                        wroteScatter = true;
                    }
                    catch (SpillAdmissionDeclinedException)
                    {
                        await Task.Delay(10);
                    }
                }
                Assert.True(wroteScatter, "Expected declinable WriteScatter to succeed after emergency offload freed local tiles.");

                foreach (var (k, data) in expected)
                {
                    Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                }

                // Single record exceeding empty usable local disk (2.5 MiB > 2 MiB usable) fails promptly with MaxLocalDiskBytes.
                var tooBig = SpillStoreTestHelpers.MakeKeyStampedPayload(500, 1, 2500 * 1024);
                var capEx = Assert.Throws<SpillCapacityException>(() =>
                    tree.Write(500, 1, new SerializableObject(new SpillTestPayload(tooBig), serializer)));
                Assert.Equal("MaxLocalDiskBytes", capEx.BudgetName);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task MaxRemoteBytes_EmergencyCompactionOfSixtyPercentLiveBlobs_HoldsCapAndFreesLocalDisk()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_emergency_compact");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            // 1 MiB cap, 256 KiB target -> 256 KiB compaction reserve, 768 KiB ordinary ceiling (exact 4x ratio of 16/4 MiB).
            var options = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 3L * 1024 * 1024, // 12 tiles total, 8 emergency -> 4 usable tiles (1 MiB)
                LocalOffloadTargetBytes = 128 * 1024,
                MaxRemoteBytes = 1024 * 1024,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 256 * 1024,
                RemoteHardCapProgressTimeoutForTests = TimeSpan.FromSeconds(15)
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                // Populate 3 blobs of ~240 KiB each (15 records x 48 KiB -> 3 blobs of 5 records = ~720 KiB <= 768 KiB ceiling).
                var expected = new Dictionary<long, byte[]>();
                for (long k = 1; k <= 15; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 48 * 1024);
                    expected[k] = p;
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                }
                await store.FlushAllAsync();
                await WaitUntilAsync(() => store.RemoteTier!.Directory.AllocatedBytes >= 15L * 48 * 1024, TimeSpan.FromSeconds(10));

                // Free 2 of every 5 keys so each blob is ~60% live (3/5 live -> above 50% proactive threshold, eligible ONLY for emergency compaction!).
                for (long k = 1; k <= 15; k++)
                {
                    if (k % 5 == 1 || k % 5 == 2)
                    {
                        tree.Free(k);
                        expected.Remove(k);
                    }
                }

                // Now push 5 tiles (~1.2 MiB > 1 MiB usable local disk) so emergency offload hits MaxRemoteBytes and triggers emergency compaction of 60%-live blobs.
                for (long k = 100; k < 125; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 48 * 1024);
                    expected[k] = p;
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                }
                await store.FlushAllAsync();

                await WaitUntilAsync(() => store.RemoteTier!.DeleteBlobsTotal > 0, TimeSpan.FromSeconds(10));
                Assert.True(store.RemoteTier!.Directory.AllocatedBytes <= options.MaxRemoteBytes);
                Assert.Null(store.TerminalFailure);

                foreach (var (k, data) in expected)
                {
                    Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task MaxRemoteBytes_UnfitCap_FailsPromptlyWithMaxRemoteBytesException()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_unfit_cap");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            // 512 KiB remote cap, 256 KiB target -> 256 KiB reserve, 256 KiB ordinary ceiling; tight 3 MiB local disk (12 tiles -> 4 usable = 1 MiB).
            var options = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 3L * 1024 * 1024,
                LocalOffloadTargetBytes = 256 * 1024,
                MaxRemoteBytes = 512 * 1024,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 256 * 1024,
                // Large progress timeout ensures failure comes from immediate Impossible detection rather than timeout.
                RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Write > 1.5 MiB of live non-freeable records so remote ceiling (256 KiB) + local disk (1 MiB) permanently saturate.
                for (long k = 1; k <= 16; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 120 * 1024)), serializer));
                }
                var ex = await Assert.ThrowsAsync<SpillCapacityException>(() => store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal("MaxRemoteBytes", ex.BudgetName);
                Assert.IsType<SpillCapacityException>(store.TerminalFailure);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task UncappedRemoteChurn_ProactiveCompactionRatioTrigger_BoundsAllocatedBytes()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_uncapped_churn");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            var options = new SpillStoreOptions
            {
                LocalOffloadTargetBytes = 256 * 1024,
                MaxRemoteBytes = -1,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 128 * 1024
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                // Run 100 churn rounds (> 10 MiB written) keeping a fixed-size live set (~192 KiB independent of round count)
                // by keeping 24 sliding 4 KiB cold anchors while overwriting 3 hot 32 KiB keys each round.
                // Without proactive compaction, ~12+ sparse blobs (> 1.5 MiB) would accumulate; compaction keeps it strictly bounded.
                for (int round = 1; round <= 100; round++)
                {
                    long anchorKey = 1000 + round;
                    tree.Write(anchorKey, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(anchorKey, 1, 4 * 1024)), serializer));
                    if (round > 24)
                    {
                        tree.Free(anchorKey - 24);
                    }
                    for (long hk = 1; hk <= 3; hk++)
                    {
                        tree.Write(hk, round, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(hk, round, 32 * 1024)), serializer));
                    }
                    await store.FlushAllAsync();
                    await WaitUntilAsync(() => store.LocalInUseBytes <= 256L * 1024, TimeSpan.FromSeconds(10));
                }

                await WaitUntilAsync(() => store.RemoteTier!.CompactionBlobsTotal > 0 && store.RemoteTier.DeleteBlobsTotal > 0, TimeSpan.FromSeconds(10));
                Assert.True(store.RemoteTier!.CompactionBlobsTotal > 0);
                Assert.True(store.RemoteTier.DeleteBlobsTotal > 0);
                // Live data is 24 * 4 KiB + 3 * 32 KiB = ~192 KiB (constant regardless of round count) across > 10 MiB written.
                Assert.True(store.RemoteTier.Directory.AllocatedBytes < 1024L * 1024);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task PersistentRemoteFailures_UploadDeleteAndNotFoundDelete_EscalateOrSucceedCleanly()
        {
            // 1. Persistent upload failure escalates with inner remote error on hard cap.
            using (var streamMem = new StreamMemoryManager("spill_remote_upload_fail"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new FaultingMemoryProvider { FailWrites = true };

                var options = new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 3L * 1024 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteMaxConsecutiveFailuresForTests = 2,
                    RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
                };

                using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    for (long k = 1; k <= 14; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 120 * 1024)), serializer));
                    }
                    var ex = await Assert.ThrowsAsync<SpillCapacityException>(() => store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.NotNull(ex.InnerException);
                    Assert.IsType<IOException>(ex.InnerException);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 2. Persistent delete failure hits deletion debt cap and escalates with inner error.
            using (var streamMem = new StreamMemoryManager("spill_remote_delete_fail"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new FaultingMemoryProvider { FailDeletes = true };

                var options = new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 3L * 1024 * 1024,
                    LocalOffloadTargetBytes = 256 * 1024,
                    MaxRemoteBytes = -1,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 128 * 1024,
                    RemoteMaxDeletionDebtBytesForTests = 128 * 1024,
                    RemoteMaxConsecutiveFailuresForTests = 2,
                    RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
                };

                using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    for (long k = 1; k <= 4; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 64 * 1024)), serializer));
                    }
                    await store.FlushAllAsync();
                    await WaitUntilAsync(() => store.RemoteTier!.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(10));

                    // Free all offloaded keys -> blobs enter Deleting and fail delete repeatedly.
                    tree.ResetTree();
                    await WaitUntilAsync(() => provider.DeleteCallCount >= 2, TimeSpan.FromSeconds(10));

                    // Pushing past local disk hard cap must escalate cleanly instead of hanging.
                    for (long k = 10; k <= 24; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 120 * 1024)), serializer));
                    }
                    var ex = await Assert.ThrowsAsync<SpillCapacityException>(() => store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.NotNull(ex.InnerException);
                    Assert.IsType<IOException>(ex.InnerException);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 3. Persistent compaction read failure under MaxRemoteBytes escalates cleanly with inner error.
            using (var streamMem = new StreamMemoryManager("spill_remote_compact_fail"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new FaultingMemoryProvider();

                var options = new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 3L * 1024 * 1024,
                    LocalOffloadTargetBytes = 256 * 1024,
                    MaxRemoteBytes = 1024 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 256 * 1024,
                    RemoteMaxConsecutiveFailuresForTests = 2,
                    RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
                };

                using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    for (long k = 1; k <= 15; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 48 * 1024)), serializer));
                    }
                    await store.FlushAllAsync();
                    await WaitUntilAsync(() => store.RemoteTier!.Directory.LiveBytes >= 10L * 48 * 1024, TimeSpan.FromSeconds(10));

                    // Make remote blobs 60% live, then fail compaction reads while pushing past local hard cap.
                    for (long k = 1; k <= 15; k++)
                    {
                        if (k % 5 == 1 || k % 5 == 2)
                        {
                            tree.Free(k);
                        }
                    }
                    provider.FailReads = true;

                    for (long k = 100; k < 114; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 120 * 1024)), serializer));
                    }
                    var ex = await Assert.ThrowsAsync<SpillCapacityException>(() => store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Equal("MaxRemoteBytes", ex.BudgetName);
                    Assert.NotNull(ex.InnerException);
                    Assert.IsType<IOException>(ex.InnerException);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 4. FileNotFoundException and DirectoryNotFoundException on delete are treated as idempotent success.
            foreach (bool useDirNotFound in new[] { false, true })
            {
                using var streamMem = new StreamMemoryManager($"spill_remote_del_notfound_{useDirNotFound}");
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new FaultingMemoryProvider
                {
                    ThrowNotFoundOnDelete = !useDirNotFound,
                    ThrowDirectoryNotFoundOnDelete = useDirNotFound
                };

                using (var store = new SpillStore(alloc, new SpillStoreOptions
                {
                    LocalOffloadTargetBytes = 128 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 256 * 1024
                }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    for (long k = 1; k <= 3; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 64 * 1024)), serializer));
                    }
                    await store.FlushAllAsync();
                    await WaitUntilAsync(() => store.RemoteTier!.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(10));

                    tree.ResetTree();
                    await WaitUntilAsync(() => store.RemoteTier!.Directory.ActiveBlobCount == 0 && store.RemoteTier.DeleteBlobsTotal > 0, TimeSpan.FromSeconds(10));
                    Assert.Equal(0L, store.RemoteTier!.FailuresTotal);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task ResetAfterRecovery_OfflineProviderSucceedsWithZeroRemoteIoAndRetriesInitOnRecovery()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_recovery_offline");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new FaultingMemoryProvider { FailInitialize = true };

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                LocalOffloadTargetBytes = 128 * 1024,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 128 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var keptTree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var resetTree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                // Non-fatal init fails cleanly while provider is offline.
                await store.InitializeRemoteAsync(throwOnProviderFailure: false);
                Assert.False(store.RemoteTier!.IsInitialized);

                // ResetAfterRecovery succeeds with ZERO remote calls while provider is offline.
                int initBefore = provider.InitCallCount;
                int delBefore = provider.DeleteCallCount;
                int writeBefore = provider.WriteCallCount;
                store.ResetAfterRecovery();
                Assert.Equal(delBefore, provider.DeleteCallCount);
                Assert.Equal(writeBefore, provider.WriteCallCount);
                Assert.Null(store.TerminalFailure);

                // Bring provider back online -> recovery wake retries init and offloads both trees into separate remote blobs.
                provider.FailInitialize = false;
                var keptPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 96 * 1024);
                var resetPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 96 * 1024);
                keptTree.Write(1, 1, new SerializableObject(new SpillTestPayload(keptPayload), serializer));
                resetTree.Write(2, 1, new SerializableObject(new SpillTestPayload(resetPayload), serializer));
                await store.FlushAllAsync();
                await WaitUntilAsync(() => store.RemoteTier.IsInitialized && store.RemoteTier.OffloadBlobsTotal >= 2, TimeSpan.FromSeconds(10));
                Assert.True(provider.InitCallCount > initBefore);

                // Now park the resetTree delete behind a cancellation-aware gate and simulate offline deletes during ResetAfterRecovery:
                // resetTree's blob enters Deleting, recovery cancels and drains the parked delete with zero new writes/inits/version-deletes,
                // and keptTree remains readable after recovery.
                var deleteEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseDelete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int parkedOnce = 0;
                provider.FailDeletes = true;
                provider.OnBeforeDeleteAsync = async (_, ct) =>
                {
                    if (Interlocked.Exchange(ref parkedOnce, 1) == 0)
                    {
                        deleteEntered.TrySetResult();
                        var ctTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        using var reg = ct.Register(() => ctTcs.TrySetResult());
                        await Task.WhenAny(releaseDelete.Task, ctTcs.Task).ConfigureAwait(false);
                        ct.ThrowIfCancellationRequested();
                    }
                };

                try
                {
                    resetTree.ResetTree();
                    Assert.True(store.RemoteTier.Directory.DeletingBytes > 0);
                    await deleteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    int initBeforeRec2 = provider.InitCallCount;
                    int writeBeforeRec2 = provider.WriteCallCount;
                    int delVerBeforeRec2 = provider.DeleteStreamVersionCallCount;
                    store.ResetAfterRecovery();
                    Assert.Equal(initBeforeRec2, provider.InitCallCount);
                    Assert.Equal(writeBeforeRec2, provider.WriteCallCount);
                    Assert.Equal(delVerBeforeRec2, provider.DeleteStreamVersionCallCount);
                    Assert.Equal(keptPayload, (await keptTree.ReadAsync(1, serializer)).Data);
                }
                finally
                {
                    provider.OnBeforeDeleteAsync = null;
                    releaseDelete.TrySetResult();
                }

                // Once deletes recover, dead blobs from resetTree are cleaned up automatically without manual wake.
                provider.FailDeletes = false;
                await WaitUntilAsync(() => store.RemoteTier.Directory.DeletingBytes == 0 && store.RemoteTier.DeleteBlobsTotal > 0, TimeSpan.FromSeconds(10));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StateManagerSync_RejectsSharingReservoirProviderAndIsolatesSharedLocalDiskRoot()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"ft_spill_isolation_{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);
            try
            {
                // 1. Sharing the exact same LocalDiskProvider instance between Reservoir and SpillStore must throw ArgumentException.
                using (var streamMem = new StreamMemoryManager("spill_shared_provider_reject"))
                {
                    using (var meter = new Meter($"spill_shared_m_{Guid.NewGuid():N}"))
                    using (var sharedProvider = new LocalDiskProvider(Path.Combine(tempDir, "shared_root")))
                    using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = sharedProvider }))
                    {
                        var opts = new StateManagerOptions
                        {
                            PersistentStorage = persistent,
                            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(tempDir, "tmp1") },
                            SpillStoreOptions = new SpillStoreOptions
                            {
                                UseSpillStore = true,
                                RemoteStorageProvider = sharedProvider
                            }
                        };
                        using var sm = new StateManagerSync<int>(opts, NullLoggerFactory.Instance, meter, "iso_stream", streamMem);
                        await Assert.ThrowsAsync<ArgumentException>(() => sm.InitializeAsync());
                    }
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                // 2. Separate LocalDiskProvider instances on the same root keep Reservoir checkpoints and __spill_* isolated.
                string sharedRoot = Path.Combine(tempDir, "shared_root2");
                using (var streamMem = new StreamMemoryManager("spill_isolated_root"))
                {
                    using (var meter = new Meter($"spill_iso_m_{Guid.NewGuid():N}"))
                    using (var reservoirProvider = new LocalDiskProvider(sharedRoot))
                    using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = reservoirProvider }))
                    {
                        var opts = new StateManagerOptions
                        {
                            PersistentStorage = persistent,
                            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(tempDir, "tmp2") },
                            SpillStoreOptions = new SpillStoreOptions
                            {
                                UseSpillStore = true,
                                LocalOffloadTargetBytes = 128 * 1024,
                                RemoteStorageProviderFactory = () => new LocalDiskProvider(sharedRoot),
                                RemoteBlobTargetBytesForTests = 256 * 1024
                            }
                        };

                        using (var sm = new StateManagerSync<int>(opts, NullLoggerFactory.Instance, meter, "iso_stream", streamMem))
                        {
                            await sm.InitializeAsync();
                            Assert.NotNull(sm.SpillStoreForTests?.RemoteTier);
                            Assert.True(sm.SpillStoreForTests!.RemoteTier!.IsInitialized);

                            var serializer = new SpillTestPayloadSerializer();
                            using (var tree = sm.SpillStoreForTests.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                            {
                                for (long k = 1; k <= 3; k++)
                                {
                                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 80 * 1024)), serializer));
                                }
                                await sm.SpillStoreForTests.FlushAllAsync();
                                await WaitUntilAsync(() => sm.SpillStoreForTests.RemoteTier.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(10));
                            }

                            await sm.CheckpointAsync();
                            Assert.True(Directory.Exists(Path.Combine(sharedRoot, "iso_stream")));
                            Assert.True(Directory.Exists(Path.Combine(sharedRoot, "__spill_iso_stream")));
                        }
                    }
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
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

        [Fact]
        public async Task RemoteMetrics_EmitAllTenInstrumentsOnlyWhenRemoteEnabled()
        {
            string localMeterName = $"spill_local_only_{Guid.NewGuid():N}";
            string remoteMeterName = $"spill_remote_on_{Guid.NewGuid():N}";
            var observedLocal = new ConcurrentBag<string>();
            var observedRemote = new ConcurrentBag<string>();
            var observedFailureOps = new ConcurrentBag<string>();

            using var listener = new MeterListener();
            listener.InstrumentPublished = (inst, l) =>
            {
                if (inst.Meter.Name == localMeterName || inst.Meter.Name == remoteMeterName)
                {
                    l.EnableMeasurementEvents(inst);
                }
            };
            listener.SetMeasurementEventCallback<long>((inst, val, tags, _) =>
            {
                if (inst.Meter.Name == localMeterName)
                {
                    observedLocal.Add(inst.Name);
                }
                else if (inst.Meter.Name == remoteMeterName)
                {
                    observedRemote.Add(inst.Name);
                    if (inst.Name == "flowtide_spill_remote_failures_total")
                    {
                        foreach (var tag in tags)
                        {
                            if (tag.Key == "op" && tag.Value is string op)
                            {
                                observedFailureOps.Add(op);
                            }
                        }
                    }
                }
            });
            listener.Start();

            using (var streamMem = new StreamMemoryManager("spill_metrics_local"))
            using (var meter = new Meter(localMeterName))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                using (var store = new SpillStore(alloc, new SpillStoreOptions { DisableRemoteSpill = true }, spillFilePath: null, meter: meter, streamName: "s_local", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    listener.RecordObservableInstruments();
                }
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            Assert.DoesNotContain(observedLocal, static n => n.StartsWith("flowtide_spill_remote_", StringComparison.Ordinal));

            using (var streamMem = new StreamMemoryManager("spill_metrics_remote"))
            using (var meter = new Meter(remoteMeterName))
            using (var provider = new MemoryFileProvider())
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                using (var store = new SpillStore(alloc, new SpillStoreOptions
                {
                    LocalOffloadTargetBytes = 128 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 256 * 1024
                }, spillFilePath: null, meter: meter, streamName: "s_remote", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    var serializer = new SpillTestPayloadSerializer();
                    for (long k = 1; k <= 3; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 80 * 1024)), serializer));
                    }
                    await store.FlushAllAsync();
                    await WaitUntilAsync(() => store.RemoteTier!.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(10));
                    listener.RecordObservableInstruments();
                }
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            string[] expectedInstruments =
            {
                "flowtide_spill_remote_bytes",
                "flowtide_spill_remote_live_bytes",
                "flowtide_spill_remote_blobs",
                "flowtide_spill_remote_deleting_bytes",
                "flowtide_spill_remote_offload_bytes_total",
                "flowtide_spill_remote_offload_blobs_total",
                "flowtide_spill_remote_read_bytes_total",
                "flowtide_spill_remote_read_requests_total",
                "flowtide_spill_remote_delete_blobs_total",
                "flowtide_spill_remote_failures_total"
            };
            foreach (var name in expectedInstruments)
            {
                Assert.Contains(name, observedRemote);
            }
            Assert.Contains("read", observedFailureOps);
            Assert.Contains("upload", observedFailureOps);
            Assert.Contains("delete", observedFailureOps);
        }

        [Fact]
        public async Task RunJournals_UnusedRunSkipsRemoteCalls_ActiveLockedPeerPreserved_MixedLockingAndMalformedSkipped()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"ft_spill_journals_{Guid.NewGuid():N}");
            string spillDir = Path.Combine(tempDir, "spill");
            string remoteDir = Path.Combine(tempDir, "remote");
            Directory.CreateDirectory(spillDir);
            Directory.CreateDirectory(remoteDir);

            try
            {
                // 1. Unused run skips all remote delete/version calls and deletes its own journal.
                using (var streamMem = new StreamMemoryManager("spill_unused_run"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    using var provider = new FaultingMemoryProvider();
                    string? ownJournalPath;
                    using (var store = new SpillStore(alloc, new SpillStoreOptions
                    {
                        LocalDirectory = spillDir,
                        RemoteStorageProvider = provider
                    }, spillFilePath: Path.Combine(spillDir, "unused.bin"), streamName: "jstream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                    {
                        await store.InitializeRemoteAsync();
                        ownJournalPath = store.RemoteTier!.OwnJournalPathForTests;
                        Assert.NotNull(ownJournalPath);
                        Assert.True(File.Exists(ownJournalPath!));
                    }
                    Assert.False(File.Exists(ownJournalPath!));
                    Assert.Equal(0, provider.DeleteCallCount);
                    Assert.Equal(0, provider.DeleteStreamVersionCallCount);
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                // 2. Plant malformed journals, invalid RunId ("", "..", traversal), SweepEligible=false journal, and an active locked peer journal.
                string providerType = typeof(TrackingLocalDiskWrapper).FullName!;
                string backendHint = Path.GetFullPath(remoteDir);
                string spillStream = SpillRemoteTier.BuildSpillStreamName("jstream");

                string malformedPath = Path.Combine(spillDir, $"spill_remote_{spillStream}_malformed.journal");
                File.WriteAllText(malformedPath, "{ not valid json");

                string traversalPath = Path.Combine(spillDir, $"spill_remote_{spillStream}_traversal.journal");
                File.WriteAllText(traversalPath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = "../escape",
                    ProviderTypeName = providerType,
                    BackendHint = backendHint,
                    SweepEligible = true,
                    PendingFileIds = new ulong[] { 1 }
                }));

                string emptyRunIdPath = Path.Combine(spillDir, $"spill_remote_{spillStream}_empty.journal");
                File.WriteAllText(emptyRunIdPath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = "",
                    ProviderTypeName = providerType,
                    BackendHint = backendHint,
                    SweepEligible = true,
                    PendingFileIds = new ulong[] { 1 }
                }));

                string ineligibleRunId = SpillRemoteTier.BuildRunId();
                string ineligiblePath = Path.Combine(spillDir, $"spill_remote_{spillStream}_{ineligibleRunId}.journal");
                File.WriteAllText(ineligiblePath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = ineligibleRunId,
                    ProviderTypeName = providerType,
                    BackendHint = backendHint,
                    SweepEligible = false,
                    PendingFileIds = new ulong[] { 2 }
                }));

                // Active peer run holding FileShare.None lock indefinitely.
                string activeRunId = SpillRemoteTier.BuildRunId();
                string activePath = Path.Combine(spillDir, $"spill_remote_{spillStream}_{activeRunId}.journal");
                using var activeLock = new FileStream(activePath, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None);
                byte[] activeBytes = JsonSerializer.SerializeToUtf8Bytes(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = activeRunId,
                    ProviderTypeName = providerType,
                    BackendHint = backendHint,
                    SweepEligible = true,
                    PendingFileIds = new ulong[] { 3 }
                });
                activeLock.Write(activeBytes, 0, activeBytes.Length);
                activeLock.Flush(flushToDisk: true);

                // Start a locking-enabled peer: MUST skip all five files and touch ZERO remote versions!
                using (var streamMem = new StreamMemoryManager("spill_peer_preserve"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    using var inner = new LocalDiskProvider(remoteDir);
                    using var wrapper = new TrackingLocalDiskWrapper(inner);
                    using (var store = new SpillStore(alloc, new SpillStoreOptions
                    {
                        LocalDirectory = spillDir,
                        RemoteStorageProvider = wrapper
                    }, spillFilePath: Path.Combine(spillDir, "peer.bin"), streamName: "jstream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                    {
                        await store.InitializeRemoteAsync();
                        Assert.True(store.RemoteTier!.IsUploadAdmissionOpen);
                        Assert.Equal(0, store.RemoteTier.PendingDeadJournalCountForTests);
                    }
                    Assert.Empty(wrapper.DeletedVersions);
                    Assert.Empty(wrapper.LiveDeleteCalls);
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                // Every non-sweepable / active journal remains intact on disk.
                Assert.True(File.Exists(malformedPath));
                Assert.True(File.Exists(traversalPath));
                Assert.True(File.Exists(emptyRunIdPath));
                Assert.True(File.Exists(ineligiblePath));
                Assert.True(File.Exists(activePath));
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
        public async Task RunJournals_LocalDiskDeadJournal_HoldsUploadAdmissionClosedNeverDeletesDeadIdsOnLiveProviderAndAdvancesFileIdFloor()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"ft_spill_localdisk_sweep_{Guid.NewGuid():N}");
            string spillDir = Path.Combine(tempDir, "spill");
            string remoteDir = Path.Combine(tempDir, "remote");
            Directory.CreateDirectory(spillDir);
            Directory.CreateDirectory(remoteDir);

            try
            {
                string spillStream = SpillRemoteTier.BuildSpillStreamName("ld_stream");
                string deadRunId = SpillRemoteTier.BuildRunId();

                // Plant dead run blobs 1..3 in LocalDiskProvider and an unlocked SweepEligible=true dead journal.
                using (var deadDisk = new LocalDiskProvider(remoteDir))
                {
                    using var initMem = new StreamMemoryManager("dead_seed");
                    await deadDisk.InitializeAsync(new StorageProviderContext(spillStream, deadRunId, initMem.CreateOperatorMemoryManager("s")));
                    for (ulong id = 1; id <= 3; id++)
                    {
                        var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 0, resumeWriterThreshold: 0));
                        await pipe.Writer.WriteAsync(new byte[128]);
                        await pipe.Writer.CompleteAsync();
                        await deadDisk.WriteDataFileAsync(id, 0, 128, false, pipe.Reader);
                    }
                }
                string deadRunDir = Path.Combine(remoteDir, spillStream, deadRunId);
                Assert.True(Directory.Exists(deadRunDir));

                string deadJournalPath = Path.Combine(spillDir, $"spill_remote_{spillStream}_{deadRunId}.journal");
                File.WriteAllText(deadJournalPath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = deadRunId,
                    ProviderTypeName = typeof(TrackingLocalDiskWrapper).FullName!,
                    BackendHint = Path.GetFullPath(remoteDir),
                    SweepEligible = true,
                    PendingFileIds = new ulong[] { 1, 2, 3 }
                }));

                // Run 1: Gate sweep, verify 0 uploads admitted while sweep is gated, then Dispose mid-sweep -> dead journal preserved!
                using (var streamMem = new StreamMemoryManager("spill_ld_dispose_during_sweep"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    using var inner = new LocalDiskProvider(remoteDir);
                    using var wrapper = new TrackingLocalDiskWrapper(inner);
                    var serializer = new SpillTestPayloadSerializer();

                    var sweepEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseSweep = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                    try
                    {
                        using (var store = new SpillStore(alloc, new SpillStoreOptions
                        {
                            LocalDirectory = spillDir,
                            LocalOffloadTargetBytes = 128 * 1024,
                            RemoteStorageProvider = wrapper,
                            RemoteBlobTargetBytesForTests = 256 * 1024
                        }, spillFilePath: Path.Combine(spillDir, "run1.bin"), streamName: "ld_stream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                        using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                        {
                            store.RemoteTier!.OnBeforeSweepDeadJournalForTests = async (_, ct) =>
                            {
                                sweepEntered.TrySetResult();
                                var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                                using var reg = ct.Register(() => tcs.TrySetResult());
                                await Task.WhenAny(releaseSweep.Task, tcs.Task).ConfigureAwait(false);
                            };

                            await store.InitializeRemoteAsync();
                            await sweepEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                            Assert.False(store.RemoteTier.IsUploadAdmissionOpen);

                            // Write local spill data past soft target while sweep is gated -> offload pass must be refused and zero uploads admitted.
                            for (long k = 1; k <= 3; k++)
                            {
                                tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 80 * 1024)), serializer));
                            }
                            await store.FlushAllAsync();
                            var blockedOutcome = await store.RunRemoteOffloadPassAsync(store.RemoteTier, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
                            Assert.Equal(RemoteWorkPassOutcome.StaleEpoch, blockedOutcome);
                            Assert.Empty(wrapper.UploadedFileIds);
                        }
                    }
                    finally
                    {
                        releaseSweep.TrySetResult();
                    }

                    // Dispose during sweep released lock WITHOUT deleting the dead journal!
                    Assert.True(File.Exists(deadJournalPath));
                    Assert.True(Directory.Exists(deadRunDir));
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                // Run 2: Complete sweep cleanly -> dead run folder & journal deleted, ZERO DeleteDataFileAsync calls hit live provider for dead IDs 1..3, and new uploads start at FileId > 3!
                using (var streamMem = new StreamMemoryManager("spill_ld_sweep_complete"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    using var inner = new LocalDiskProvider(remoteDir);
                    using var wrapper = new TrackingLocalDiskWrapper(inner);
                    var serializer = new SpillTestPayloadSerializer();

                    using (var store = new SpillStore(alloc, new SpillStoreOptions
                    {
                        LocalDirectory = spillDir,
                        LocalOffloadTargetBytes = 128 * 1024,
                        RemoteStorageProvider = wrapper,
                        RemoteBlobTargetBytesForTests = 256 * 1024
                    }, spillFilePath: Path.Combine(spillDir, "run2.bin"), streamName: "ld_stream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                    using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                    {
                        await store.InitializeRemoteAsync();
                        await WaitUntilAsync(() => store.RemoteTier!.IsUploadAdmissionOpen, TimeSpan.FromSeconds(10));

                        Assert.False(File.Exists(deadJournalPath));
                        Assert.False(Directory.Exists(deadRunDir));
                        Assert.Contains(deadRunId, wrapper.DeletedVersions);
                        // Behavioral GetStoredDataFileIdsAsync check saw 0 blobs in currentRunId -> zero dead-id DeleteDataFileAsync calls on live provider!
                        Assert.DoesNotContain(1UL, wrapper.LiveDeleteCalls);
                        Assert.DoesNotContain(2UL, wrapper.LiveDeleteCalls);
                        Assert.DoesNotContain(3UL, wrapper.LiveDeleteCalls);

                        var expected = new Dictionary<long, byte[]>();
                        for (long k = 1; k <= 3; k++)
                        {
                            var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 80 * 1024);
                            expected[k] = p;
                            tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                        }
                        await store.FlushAllAsync();
                        await WaitUntilAsync(() => store.RemoteTier!.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(10));

                        Assert.NotEmpty(wrapper.UploadedFileIds);
                        Assert.All(wrapper.UploadedFileIds, id => Assert.True(id > 3UL, $"Expected FileId > 3 after dead floor, got {id}."));

                        foreach (var (k, data) in expected)
                        {
                            Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                        }
                    }

                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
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

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task RunJournals_WrappedMemoryProvider_FailedDisposePreservesJournalAndSweepsBeforeAdmittingUploads(bool supportsFileListing)
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"ft_spill_wrap_sweep_{supportsFileListing}_{Guid.NewGuid():N}");
            string spillDir = Path.Combine(tempDir, "spill");
            Directory.CreateDirectory(spillDir);

            try
            {
                using var sharedMemory = new MemoryFileProvider();
                var wrapper = new NonRangeWrappedMemoryProvider(sharedMemory, supportsFileListing);
                var serializer = new SpillTestPayloadSerializer();

                // Run 1: Offload blobs, then fail deletes during Dispose -> journal preserved with exact PendingFileIds!
                string? preservedJournalPath;
                ulong[] oldFileIds;
                using (var streamMem = new StreamMemoryManager("spill_wrap_run1"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    using (var store = new SpillStore(alloc, new SpillStoreOptions
                    {
                        LocalDirectory = spillDir,
                        LocalOffloadTargetBytes = 128 * 1024,
                        RemoteStorageProvider = wrapper,
                        RemoteBlobTargetBytesForTests = 128 * 1024
                    }, spillFilePath: Path.Combine(spillDir, "wrap1.bin"), streamName: "wrap_stream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                    using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                    {
                        for (long k = 1; k <= 4; k++)
                        {
                            tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 64 * 1024)), serializer));
                        }
                        await store.FlushAllAsync();
                        await WaitUntilAsync(() => store.RemoteTier!.OffloadBlobsTotal >= 2, TimeSpan.FromSeconds(10));
                        preservedJournalPath = store.RemoteTier!.OwnJournalPathForTests;
                        oldFileIds = (await sharedMemory.GetStoredDataFileIdsAsync()).ToArray();
                        Assert.True(oldFileIds.Length >= 2);

                        wrapper.FailDeletes = true;
                    }
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                Assert.NotNull(preservedJournalPath);
                Assert.True(File.Exists(preservedJournalPath!));

                // Run 2: Restart while deletes STILL fail -> 0 new uploads admitted while old files remain; once deletes succeed, old files disappear, journal is removed, and new uploads succeed!
                using (var streamMem = new StreamMemoryManager("spill_wrap_run2"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    int writesBeforeRun2 = wrapper.WriteCalls;

                    using (var store = new SpillStore(alloc, new SpillStoreOptions
                    {
                        LocalDirectory = spillDir,
                        LocalOffloadTargetBytes = 128 * 1024,
                        RemoteStorageProvider = wrapper,
                        RemoteBlobTargetBytesForTests = 256 * 1024
                    }, spillFilePath: Path.Combine(spillDir, "wrap2.bin"), streamName: "wrap_stream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                    using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                    {
                        await store.InitializeRemoteAsync();
                        Assert.False(store.RemoteTier!.IsUploadAdmissionOpen);

                        var expected = new Dictionary<long, byte[]>();
                        for (long k = 10; k < 13; k++)
                        {
                            var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 80 * 1024);
                            expected[k] = p;
                            tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                        }
                        await store.FlushAllAsync();
                        // Wait until the sweep worker retries at least twice while deletes fail, verifying zero uploads admitted.
                        await WaitUntilAsync(() => store.RemoteTier.FailuresTotal >= 2, TimeSpan.FromSeconds(5));

                        // While dead-journal deletes keep failing, zero new uploads are admitted and old files remain.
                        Assert.Equal(writesBeforeRun2, wrapper.WriteCalls);
                        Assert.True(File.Exists(preservedJournalPath!));

                        // Unblock deletes -> dead files disappear, old journal deleted, upload admission opens, new data offloads & reads back!
                        wrapper.FailDeletes = false;
                        store.RemoteTier.SignalWorker();

                        await WaitUntilAsync(() => store.RemoteTier.IsUploadAdmissionOpen && store.RemoteTier.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(10));
                        Assert.False(File.Exists(preservedJournalPath!));

                        var remainingStored = (await sharedMemory.GetStoredDataFileIdsAsync()).ToHashSet();
                        foreach (ulong oldId in oldFileIds)
                        {
                            Assert.DoesNotContain(oldId, remainingStored);
                        }
                        foreach (var (k, data) in expected)
                        {
                            Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                        }
                    }

                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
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

        [Fact]
        public async Task RunJournals_InitFailsThenSucceeds_SweepsOnlyAfterInitSucceeds()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"ft_spill_init_gate_{Guid.NewGuid():N}");
            string spillDir = Path.Combine(tempDir, "spill");
            string remoteDir = Path.Combine(tempDir, "remote");
            Directory.CreateDirectory(spillDir);
            Directory.CreateDirectory(remoteDir);

            try
            {
                string spillStream = SpillRemoteTier.BuildSpillStreamName("init_gate_stream");
                string deadRunId = SpillRemoteTier.BuildRunId();
                string deadJournalPath = Path.Combine(spillDir, $"spill_remote_{spillStream}_{deadRunId}.journal");
                File.WriteAllText(deadJournalPath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = deadRunId,
                    ProviderTypeName = typeof(TrackingLocalDiskWrapper).FullName!,
                    BackendHint = Path.GetFullPath(remoteDir),
                    SweepEligible = true,
                    PendingFileIds = new ulong[] { 1, 2 }
                }));

                using var streamMem = new StreamMemoryManager("spill_init_gate");
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                using var inner = new LocalDiskProvider(remoteDir);
                using var wrapper = new TrackingLocalDiskWrapper(inner) { FailInitialize = true };

                using (var store = new SpillStore(alloc, new SpillStoreOptions
                {
                    LocalDirectory = spillDir,
                    LocalOffloadTargetBytes = 128 * 1024,
                    RemoteStorageProvider = wrapper,
                    RemoteBlobTargetBytesForTests = 256 * 1024
                }, spillFilePath: Path.Combine(spillDir, "gate.bin"), streamName: "init_gate_stream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    await store.InitializeRemoteAsync(throwOnProviderFailure: false);
                    Assert.False(store.RemoteTier!.IsInitialized);
                    Assert.False(store.RemoteTier.IsUploadAdmissionOpen);

                    // Create soft-offload demand while provider stays offline so the worker actively retries init,
                    // and assert ZERO sweep calls touch the uninitialized provider.
                    var serializer = new SpillTestPayloadSerializer();
                    for (long k = 1; k <= 3; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 80 * 1024)), serializer));
                    }
                    await store.FlushAllAsync();
                    await WaitUntilAsync(() => wrapper.InitFailureCount >= 2, TimeSpan.FromSeconds(5));
                    Assert.Empty(wrapper.DeletedVersions);
                    Assert.Empty(wrapper.LiveDeleteCalls);
                    Assert.True(File.Exists(deadJournalPath));

                    // Bring provider online -> InitializeAsync succeeds -> dead journal sweeps -> admission opens.
                    wrapper.FailInitialize = false;
                    await store.InitializeRemoteAsync();
                    await WaitUntilAsync(() => store.RemoteTier.IsUploadAdmissionOpen, TimeSpan.FromSeconds(10));

                    Assert.True(store.RemoteTier.IsInitialized);
                    Assert.Contains(deadRunId, wrapper.DeletedVersions);
                    Assert.False(File.Exists(deadJournalPath));
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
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
        public async Task RunJournals_NonListingFactoryProvider_SweepsDeadRunViaTemporaryInstanceAndDisposesIt()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"ft_spill_nonlist_factory_{Guid.NewGuid():N}");
            string spillDir = Path.Combine(tempDir, "spill");
            Directory.CreateDirectory(spillDir);

            try
            {
                using var sharedMemory = new MemoryFileProvider();
                var createdInstances = new ConcurrentBag<NonRangeWrappedMemoryProvider>();
                int disposedTempCount = 0;

                // Seed dead blobs directly in sharedMemory and write a matching dead journal.
                string spillStream = SpillRemoteTier.BuildSpillStreamName("factory_nonlist_stream");
                string deadRunId = SpillRemoteTier.BuildRunId();
                for (ulong id = 1; id <= 2; id++)
                {
                    var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 0, resumeWriterThreshold: 0));
                    await pipe.Writer.WriteAsync(new byte[64]);
                    await pipe.Writer.CompleteAsync();
                    await sharedMemory.WriteDataFileAsync(id, 0, 64, false, pipe.Reader);
                }

                string deadJournalPath = Path.Combine(spillDir, $"spill_remote_{spillStream}_{deadRunId}.journal");
                File.WriteAllText(deadJournalPath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = deadRunId,
                    ProviderTypeName = typeof(TrackingDisposableNonListingProvider).FullName!,
                    BackendHint = string.Empty,
                    SweepEligible = true,
                    PendingFileIds = new ulong[] { 1, 2 }
                }));

                var tempRunIds = new ConcurrentBag<string>();
                using var streamMem = new StreamMemoryManager("spill_nonlist_factory");
                var alloc = streamMem.CreateOperatorMemoryManager("spill");

                using (var store = new SpillStore(alloc, new SpillStoreOptions
                {
                    LocalDirectory = spillDir,
                    RemoteStorageProviderFactory = () => new TrackingDisposableNonListingProvider(
                        sharedMemory,
                        onInit: version => tempRunIds.Add(version),
                        onDispose: () => Interlocked.Increment(ref disposedTempCount))
                }, spillFilePath: Path.Combine(spillDir, "nlf.bin"), streamName: "factory_nonlist_stream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await store.InitializeRemoteAsync();
                    await WaitUntilAsync(() => store.RemoteTier!.IsUploadAdmissionOpen, TimeSpan.FromSeconds(10));

                    Assert.False(File.Exists(deadJournalPath));
                    Assert.Contains(deadRunId, tempRunIds);
                    Assert.Equal(1, Volatile.Read(ref disposedTempCount));
                    Assert.Empty(await sharedMemory.GetStoredDataFileIdsAsync());
                }

                Assert.Equal(2, Volatile.Read(ref disposedTempCount));
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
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
        public async Task FailedRemoteDelete_OnQuietStream_RetriesAndCompletesWithoutExternalWake()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_delete_retry_quiet");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new FaultingMemoryProvider();
            int payloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                LocalOffloadTargetBytes = 256 * 1024,
                RemoteBlobTargetBytesForTests = 256 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                for (long k = 1; k <= 4; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                }
                await store.FlushAllAsync();
                Assert.Equal(RemoteWorkPassOutcome.Progressed,
                    await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                Assert.Equal(1, store.RemoteTier!.Directory.ActiveBlobCount);

                // Inject a single transient delete failure, then make deletes succeed again with no further stream activity.
                provider.FailDeletes = true;
                for (long k = 1; k <= 4; k++)
                {
                    tree.Free(k);
                }
                await WaitUntilAsync(() => provider.DeleteFailureCount >= 1, TimeSpan.FromSeconds(5));
                provider.FailDeletes = false;

                // The worker must wake after backoff and finish draining the queued delete without any external signal.
                await WaitUntilAsync(() => store.RemoteTier!.Directory.ActiveBlobCount == 0 && store.RemoteTier.Directory.DeletingBytes == 0, TimeSpan.FromSeconds(3));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task Compaction_TruncatedRemoteBlobAtRecordBoundary_RecordsFailureInsteadOfSpinning()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_compact_truncated");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();
            int payloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                LocalOffloadTargetBytes = 256 * 1024,
                RemoteBlobTargetBytesForTests = 256 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                for (long k = 1; k <= 4; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                }
                await store.FlushAllAsync();

                var offloadOutcome = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
                Assert.Equal(RemoteWorkPassOutcome.Progressed, offloadOutcome);

                // Free one record so the blob is sparse, then truncate the remote blob to 0 bytes (at record boundary 0).
                tree.Free(1);
                var ids = (await provider.GetStoredDataFileIdsAsync()).ToList();
                Assert.Single(ids);
                await provider.WriteDataFileAsync(ids[0], 0, 0, false, new SequencePipeReader(ReadOnlyMemory<byte>.Empty));

                var cmpOutcome = await store.RunRemoteCompactionPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, CancellationToken.None);
                Assert.Equal(RemoteWorkPassOutcome.Failed, cmpOutcome);
                Assert.True(store.RemoteTier!.FailuresTotal >= 1);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyOffload_AtOrdinaryCeilingWithLessThanTargetReclaimable_CompactsAndSucceeds()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_ceiling_partial_reclaim");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();
            int payloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;
            int targetBytes = 512 * 1024;

            // MaxRemoteBytes = 2 * target (1 MiB): CompactionReserveBytes = 512 KiB, ordinary ceiling = 512 KiB.
            // MaxLocalDiskBytes = 4 MiB (16 tiles = 8 emergency reserve + 8 usable = 2 MiB usable).
            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                MaxLocalDiskBytes = 4 * 1024 * 1024,
                LocalOffloadTargetBytes = 4 * 1024 * 1024,
                MaxRemoteBytes = 2 * targetBytes,
                RemoteBlobTargetBytesForTests = targetBytes,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();

                // Fill remote to its 512 KiB ordinary ceiling with one 512 KiB blob (8 x 64 KiB records).
                for (long k = 1; k <= 8; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                }
                await store.FlushAllAsync();
                Assert.Equal(RemoteWorkPassOutcome.Progressed,
                    await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                Assert.Equal(targetBytes, store.RemoteTier!.Directory.AllocatedBytes);

                // Free half of that blob (256 KiB reclaimable < 512 KiB target).
                for (long k = 1; k <= 4; k++)
                {
                    tree.Free(k);
                }

                // Write 9 single-tile batches (4 x 60 KiB = 240 KiB <= 262,136 B usable per tile) -> 9 tiles > 8 usable local tiles;
                // remote has 256 KiB reclaimable via compaction (< 512 KiB target), so offloading 1 tile (240 KiB) must succeed.
                int tileBatchPayloadLen = 60 * 1024;
                for (int batch = 0; batch < 9; batch++)
                {
                    for (int j = 0; j < 4; j++)
                    {
                        long k = 100 + batch * 4 + j;
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, tileBatchPayloadLen)), serializer));
                    }
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                Assert.Null(store.TerminalFailure);
                Assert.True(store.RemoteTier.CompactionBlobsTotal > 0);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task StateManagerSync_CachedReservoirSharingUnderlyingProvider_IsRejectedWithoutDisposingProvider(bool useFactory)
        {
            using var streamMem = new StreamMemoryManager($"spill_cached_reservoir_guard_{useFactory}");
            int sharedProviderDisposeCount = 0;
            using var underlyingProvider = new TrackingDisposableNonListingProvider(new MemoryFileProvider(), _ => { }, () => Interlocked.Increment(ref sharedProviderDisposeCount));
            using var cacheProvider = new MemoryFileProvider();

            var reservoir = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = underlyingProvider,
                CacheProvider = cacheProvider
            });

            var spillOptions = new SpillStoreOptions
            {
                UseSpillStore = true
            };
            if (useFactory)
            {
                spillOptions.RemoteStorageProviderFactory = () => underlyingProvider;
            }
            else
            {
                spillOptions.RemoteStorageProvider = underlyingProvider;
            }

            var options = new StateManagerOptions
            {
                PersistentStorage = reservoir,
                SpillStoreOptions = spillOptions
            };

            using var meter = new Meter($"test_cached_reservoir_guard_{Guid.NewGuid():N}");
            using (var stateManager = new StateManagerSync<int>(
                options,
                NullLoggerFactory.Instance,
                meter,
                "cached_guard_stream",
                streamMem))
            {
                await Assert.ThrowsAsync<ArgumentException>(() => stateManager.InitializeAsync());
                Assert.Equal(0, Volatile.Read(ref sharedProviderDisposeCount));
            }
            Assert.Equal(0, Volatile.Read(ref sharedProviderDisposeCount));
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task LocalDiskProvider_EndToEndOffloadRangeReadAndCreatorLockingOverride_WorkCorrectly()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"ft_spill_ld_e2e_{Guid.NewGuid():N}");
            string spillDir = Path.Combine(tempDir, "spill");
            string remoteDir = Path.Combine(tempDir, "remote");
            Directory.CreateDirectory(spillDir);
            Directory.CreateDirectory(remoteDir);

            try
            {
                // 1. Direct range-capable LocalDiskProvider end-to-end offload + single/batch range read-back.
                using (var streamMem = new StreamMemoryManager("spill_ld_e2e_range"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    var serializer = new SpillTestPayloadSerializer();

                    using (var localDisk = new LocalDiskProvider(remoteDir))
                    using (var store = new SpillStore(alloc, new SpillStoreOptions
                    {
                        LocalDirectory = spillDir,
                        LocalOffloadTargetBytes = 128 * 1024,
                        RemoteStorageProvider = localDisk,
                        RemoteBlobTargetBytesForTests = 256 * 1024
                    }, spillFilePath: Path.Combine(spillDir, "e2e.bin"), streamName: "ld_e2e", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                    using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                    {
                        Assert.True(store.RemoteTier!.SupportsRangeReads);
                        var expected = new Dictionary<long, byte[]>();
                        for (long k = 1; k <= 6; k++)
                        {
                            var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 64 * 1024);
                            expected[k] = p;
                            tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                        }
                        await store.FlushAllAsync();
                        await WaitUntilAsync(() => store.LocalInUseBytes == 0 && store.RemoteTier.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(10));

                        foreach (var (k, data) in expected)
                        {
                            Assert.True(tree.Table.TryGet(k, out var entry));
                            Assert.Equal(SpillLocationKind.RemoteBlob, entry.LocationKind);
                            Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                        }

                        var batchResults = new SpillTestPayload?[6];
                        await tree.ReadBatchAsync(new long[] { 1, 2, 3, 4, 5, 6 }, serializer, batchResults);
                        for (int i = 0; i < 6; i++)
                        {
                            Assert.Equal(expected[i + 1], batchResults[i]!.Data);
                        }
                        Assert.True(store.RemoteTier.ReadRequestsTotal > 0);
                    }

                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                // 2. Creator with FileLockingProbeOverrideForTests = false writes SweepEligible=false so locking peers skip it.
                string noLockSpillDir = Path.Combine(tempDir, "nolock_spill");
                Directory.CreateDirectory(noLockSpillDir);
                string noLockJournalPath;
                using var sharedNoLockProvider = new FaultingMemoryProvider();
                using (var streamMem = new StreamMemoryManager("spill_creator_nolock"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    var serializer = new SpillTestPayloadSerializer();
                    using (var store = new SpillStore(alloc, new SpillStoreOptions
                    {
                        LocalDirectory = noLockSpillDir,
                        RemoteStorageProvider = sharedNoLockProvider,
                        RemoteBlobTargetBytesForTests = 128 * 1024,
                        DisableProactiveRemoteOffloadForTests = true,
                        FileLockingProbeOverrideForTests = false
                    }, spillFilePath: Path.Combine(noLockSpillDir, "nolock.bin"), streamName: "nolock_stream", transportOverride: new InMemoryFaultRawFileTransport(4096)))
                    using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                    {
                        await store.InitializeRemoteAsync();
                        noLockJournalPath = store.RemoteTier!.OwnJournalPathForTests!;
                        Assert.NotNull(noLockJournalPath);
                        tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 64 * 1024)), serializer));
                        await store.FlushAllAsync();
                        Assert.Equal(RemoteWorkPassOutcome.Progressed,
                            await store.RunRemoteOffloadPassAsync(store.RemoteTier, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                        // Fail deletes during Dispose so the journal is closed and preserved on disk for inspection and peer sweep verification.
                        sharedNoLockProvider.FailDeletes = true;
                    }
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                Assert.True(File.Exists(noLockJournalPath));
                using (var doc = JsonDocument.Parse(File.ReadAllBytes(noLockJournalPath)))
                {
                    Assert.False(doc.RootElement.GetProperty("SweepEligible").GetBoolean());
                }

                // A locking-enabled peer must NOT sweep the SweepEligible=false journal.
                sharedNoLockProvider.FailDeletes = false;
                using (var streamMem = new StreamMemoryManager("spill_peer_skips_nolock"))
                {
                    var alloc = streamMem.CreateOperatorMemoryManager("spill");
                    using var peer = new SpillStore(alloc, new SpillStoreOptions
                    {
                        LocalDirectory = noLockSpillDir,
                        RemoteStorageProvider = sharedNoLockProvider
                    }, spillFilePath: Path.Combine(noLockSpillDir, "peer.bin"), streamName: "nolock_stream", transportOverride: new InMemoryFaultRawFileTransport(4096));
                    await peer.InitializeRemoteAsync();
                    Assert.True(peer.RemoteTier!.IsUploadAdmissionOpen);
                    Assert.Equal(0, peer.RemoteTier.PendingDeadJournalCountForTests);
                    Assert.True(File.Exists(noLockJournalPath));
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

        [Fact]
        public async Task CorruptLocalPackedTile_DuringEmergencyOffload_TriggersTerminalFailurePromptly()
        {
            using var streamMem = new StreamMemoryManager("spill_corrupt_local_offload");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();
            var transport = new InMemoryFaultRawFileTransport(4096);

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                MaxLocalDiskBytes = 3L * 1024 * 1024,
                RemoteStorageProvider = provider,
                DisableProactiveRemoteOffloadForTests = true,
                RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
            }, spillFilePath: null, transportOverride: transport))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                for (long k = 1; k <= 4; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 200 * 1024)), serializer));
                }
                await store.FlushAllAsync();

                // Corrupt tile 0 header so ScanAndPackOffloadVictims hits InvalidDataException.
                var bad = new byte[4096];
                Array.Fill(bad, (byte)0xFF);
                RawTransferHelper.WriteExact(transport, 0, bad);

                var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
                {
                    for (long k = 5; k <= 12; k++)
                    {
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 200 * 1024)), serializer));
                    }
                    await store.FlushAllAsync();
                }).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(
                    ex is InvalidDataException || (ex is IOException && ex.InnerException is InvalidDataException),
                    $"Expected InvalidDataException (direct or wrapped in terminal IOException), got {ex.GetType().Name}: {ex.Message}");
                Assert.IsType<InvalidDataException>(store.TerminalFailure);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        private sealed class TrackingDisposableNonListingProvider : IReservoirStorageProvider
        {
            private readonly MemoryFileProvider _inner;
            private readonly Action<string> _onInit;
            private readonly Action _onDispose;

            public TrackingDisposableNonListingProvider(MemoryFileProvider inner, Action<string> onInit, Action onDispose)
            {
                _inner = inner;
                _onInit = onInit;
                _onDispose = onDispose;
            }

            public bool SupportsFileListing => false;
            public Task<PipeReader?> ReadStreamsMetadataFileAsync(string streamName, CancellationToken ct = default) => _inner.ReadStreamsMetadataFileAsync(streamName, ct);
            public Task WriteStreamsMetadataFileAsync(string streamName, PipeReader data, CancellationToken ct = default) => _inner.WriteStreamsMetadataFileAsync(streamName, data, ct);
            public Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken ct = default) => _inner.DeleteStreamVersionAsync(streamName, streamVersion, ct);
            public Task InitializeAsync(StorageProviderContext providerContext, CancellationToken ct = default)
            {
                _onInit(providerContext.StreamVersion);
                return _inner.InitializeAsync(providerContext, ct);
            }
            public Task<IEnumerable<ulong>> ListDataFilesAboveVersionAsync(ulong minVersion, CancellationToken ct = default) => _inner.ListDataFilesAboveVersionAsync(minVersion, ct);
            public Task<PipeReader?> ReadCheckpointRegistryFileAsync(CancellationToken ct = default) => _inner.ReadCheckpointRegistryFileAsync(ct);
            public Task WriteCheckpointRegistryFile(PipeReader data, CancellationToken ct = default) => _inner.WriteCheckpointRegistryFile(data, ct);
            public Task<IEnumerable<ulong>> GetStoredDataFileIdsAsync(CancellationToken ct = default) => throw new NotSupportedException();
            public Task<PipeReader> ReadCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken ct = default) => _inner.ReadCheckpointFileAsync(checkpointVersion, ct);
            public Task WriteCheckpointFileAsync(CheckpointId checkpointVersion, PipeReader data, CancellationToken ct = default) => _inner.WriteCheckpointFileAsync(checkpointVersion, data, ct);
            public Task DeleteCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken ct = default) => _inner.DeleteCheckpointFileAsync(checkpointVersion, ct);
            public Task<IEnumerable<CheckpointId>> ListCheckpointFilesAsync(CancellationToken ct = default) => _inner.ListCheckpointFilesAsync(ct);
            public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken ct = default) => _inner.WriteDataFileAsync(fileId, crc64, size, isBundled, data, ct);
            public Task DeleteDataFileAsync(ulong fileId, CancellationToken ct = default) => _inner.DeleteDataFileAsync(fileId, ct);
            public Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken ct = default) => _inner.ReadDataFileAsync(fileId, fileSize, ct);
            public ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken ct = default) where T : ICacheObject => _inner.ReadAsync(fileId, offset, length, crc32, stateSerializer, ct);
            public ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken ct = default) => _inner.GetMemoryAsync(fileId, offset, length, crc32, ct);
            public void Dispose() => _onDispose();
        }
    }
}
