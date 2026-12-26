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
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using System.Reflection;
using System.Text.Json;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillRemoteJournalFailureTests
    {
        [Fact]
        public async Task EmergencyOffload_PersistentLocalJournalWriteFailure_EscalatesCapacityExceptionInsteadOfLivelocking()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_journal_livelock_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_journal_livelock");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new MemoryFileProvider();
                var serializer = new SpillTestPayloadSerializer();

                using (var store = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    MaxLocalDiskBytes = 4 * 1024 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 256 * 1024,
                    DisableProactiveRemoteOffloadForTests = true,
                    RemoteMaxConsecutiveFailuresForTests = 3,
                    RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMilliseconds(250)
                }, spillFilePath: Path.Combine(localDirectory, "spill.bin"), streamName: "journal_livelock",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    await store.InitializeRemoteAsync();

                    // Block .ids creation permanently on both Windows and Linux by occupying the .ids path with a directory.
                    string journalPath = Assert.Single(Directory.GetFiles(localDirectory, "*.journal"));
                    Directory.CreateDirectory(journalPath + ".ids");

                    // Fill all 8 usable local tiles (MaxLocalDiskBytes = 4 MiB = 16 tiles: 8 reserve + 8 usable).
                    int payloadLen = 60 * 1024;
                    for (int batch = 0; batch < 8; batch++)
                    {
                        for (int j = 0; j < 4; j++)
                        {
                            long k = 1 + batch * 4 + j;
                            tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                        }
                        await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                    }

                    // 9th batch triggers emergency hard-cap offload; persistent local journal failure must escalate SpillCapacityException promptly.
                    for (int j = 0; j < 4; j++)
                    {
                        long k = 1 + 8 * 4 + j;
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                    }

                    var flushTask = store.FlushAllAsync();
                    var completed = await Task.WhenAny(flushTask, Task.Delay(TimeSpan.FromSeconds(2)));
                    Assert.True(ReferenceEquals(completed, flushTask),
                        $"Emergency offload livelocked instead of escalating SpillCapacityException (DeleteBlobsTotal={store.RemoteTier!.DeleteBlobsTotal}).");
                    await Assert.ThrowsAsync<SpillCapacityException>(async () => await flushTask);
                    Assert.Equal(0L, store.RemoteTier!.FailuresTotal);
                    Assert.Equal(0L, store.RemoteTier!.DeleteBlobsTotal);
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        [Fact]
        public async Task DeadJournalScan_AppendLogInitiallyUnreadable_RetriesBeforeCompletingCleanup()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_unreadable_ids_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                const string streamName = "unreadable_ids";
                string spillStreamName = SpillRemoteTier.BuildSpillStreamName(streamName);
                const string runId = "r_0000000000000001_00000000000000000000000000000001";
                string journalPath = Path.Combine(localDirectory, $"spill_remote_{spillStreamName}_{runId}.journal");
                File.WriteAllText(journalPath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStreamName,
                    RunId = runId,
                    ProviderTypeName = typeof(MemoryFileProvider).FullName!,
                    BackendHint = string.Empty,
                    SweepEligible = true,
                    PendingFileIds = Array.Empty<ulong>()
                }));
                File.WriteAllBytes(journalPath + ".ids", BitConverter.GetBytes(42UL));
                using var streamMemory = new StreamMemoryManager("spill_unreadable_ids");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new MemoryFileProvider();
                provider.SetFileData(42, new byte[] { 1, 2, 3 });
                var logger = new CleanupFinishedLogger();
                using (var store = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    RemoteStorageProvider = provider,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "spill.bin"), streamName: streamName,
                    logger: logger, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    using (var lockedIds = new FileStream(journalPath + ".ids", FileMode.Open, FileAccess.ReadWrite, FileShare.None))
                    {
                        await store.InitializeRemoteAsync();
                    }
                    await logger.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.False(provider.DataFileExists(42), "Cleanup must replay upload IDs after their append log becomes readable.");
                    Assert.False(File.Exists(journalPath));
                    Assert.True(store.RemoteTier!.IsUploadAdmissionOpen);
                }
                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        private sealed class CleanupFinishedLogger : ILogger
        {
            private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public Task Completion => _completion.Task;

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (formatter(state, exception).Contains("finished dead-journal cleanup", StringComparison.Ordinal))
                {
                    _completion.TrySetResult();
                }
            }
        }
        private sealed class FailingDeleteMemoryProvider : MemoryFileProvider, IReservoirStorageProvider
        {
            public bool FailDeletes { get; set; }

            public new Task DeleteDataFileAsync(ulong fileId, CancellationToken cancellationToken = default)
                => FailDeletes
                    ? Task.FromException(new IOException("Injected remote delete failure."))
                    : base.DeleteDataFileAsync(fileId, cancellationToken);

            public new Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken cancellationToken = default)
                => FailDeletes
                    ? Task.FromException(new IOException("Injected remote version delete failure."))
                    : base.DeleteStreamVersionAsync(streamName, streamVersion, cancellationToken);
        }

        private sealed class FailingJournalWriteStream : FileStream
        {
            public FailingJournalWriteStream(string path)
                : base(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None)
            {
            }

            public override void Write(byte[] buffer, int offset, int count)
                => throw new IOException("Injected local disk write failure after truncation.");

            public override void Write(ReadOnlySpan<byte> buffer)
                => throw new IOException("Injected local disk write failure after truncation.");
        }

        private sealed class GatedInitMemoryProvider : MemoryFileProvider, IReservoirStorageProvider
        {
            private readonly TaskCompletionSource _initEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _releaseInit = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public Task InitEntered => _initEntered.Task;
            public void ReleaseInit() => _releaseInit.TrySetResult();

            public new async Task InitializeAsync(StorageProviderContext context, CancellationToken cancellationToken = default)
            {
                await base.InitializeAsync(context, cancellationToken).ConfigureAwait(false);
                _initEntered.TrySetResult();
                await _releaseInit.Task.ConfigureAwait(false);
            }
        }

        [Fact]
        public async Task AppendLog_WriteFailureDropsBrokenHandleAndReopensCleanly()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_ids_reopen_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_ids_reopen");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new MemoryFileProvider();

                using (var store = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    RemoteStorageProvider = provider,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "spill.bin"), streamName: "ids_reopen",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await store.InitializeRemoteAsync();
                    var remote = store.RemoteTier!;
                    string idsPath = remote.OwnJournalPathForTests! + ".ids";
                    File.WriteAllBytes(idsPath, Array.Empty<byte>());

                    var idsField = typeof(SpillRemoteTier).GetField("_ownJournalIdsStream", BindingFlags.NonPublic | BindingFlags.Instance)!;
                    var brokenStream = new FailingJournalWriteStream(idsPath);
                    idsField.SetValue(remote, brokenStream);

                    Assert.Throws<IOException>(() => remote.RecordPendingFileIdBeforeUpload(10));
                    Assert.Null(idsField.GetValue(remote));

                    // Subsequent upload must reopen the append log cleanly and persist the new ID.
                    remote.RecordPendingFileIdBeforeUpload(11);
                    Assert.NotNull(idsField.GetValue(remote));
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        [Fact]
        public async Task AppendLog_OptionalCompactionFailure_BacksOffThresholdWithoutFailingUploads()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_compaction_backoff_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_compaction_backoff");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new MemoryFileProvider();

                using (var store = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    RemoteStorageProvider = provider,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "spill.bin"), streamName: "compaction_backoff",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await store.InitializeRemoteAsync();
                    var remote = store.RemoteTier!;
                    string journalPath = remote.OwnJournalPathForTests!;

                    // Block atomic .tmp state rewrite with a directory and position append count right at the compaction threshold.
                    Directory.CreateDirectory(journalPath + ".tmp");
                    var appendedField = typeof(SpillRemoteTier).GetField("_journalIdsAppendedCount", BindingFlags.NonPublic | BindingFlags.Instance)!;
                    var thresholdField = typeof(SpillRemoteTier).GetField("_journalIdsCompactionThreshold", BindingFlags.NonPublic | BindingFlags.Instance)!;
                    appendedField.SetValue(remote, 255);

                    remote.RecordPendingFileIdBeforeUpload(100);
                    Assert.Equal(512, (int)thresholdField.GetValue(remote)!);
                    Assert.Equal(0, (int)appendedField.GetValue(remote)!);
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        [Fact]
        public async Task InitializeAsync_DisposedDuringProviderInit_PreservesObjectDisposedWithoutCountingRemoteFailure()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_init_dispose_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_init_dispose");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new GatedInitMemoryProvider();

                var store = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    RemoteStorageProvider = provider,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "spill.bin"), streamName: "init_dispose",
                    transportOverride: new InMemoryFaultRawFileTransport(4096));

                Task initTask = store.InitializeRemoteAsync();
                Task? disposeTask = null;
                try
                {
                    await provider.InitEntered.WaitAsync(TimeSpan.FromSeconds(5));
                    store.RemoteTier!.OnBeforeDrainWaitForTests = () => provider.ReleaseInit();
                    disposeTask = Task.Run(store.Dispose);

                    await Assert.ThrowsAsync<ObjectDisposedException>(() => initTask.WaitAsync(TimeSpan.FromSeconds(5)));
                    await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(0L, store.RemoteTier.FailuresTotal);
                }
                finally
                {
                    provider.ReleaseInit();
                    store.Dispose();
                    if (disposeTask != null)
                    {
                        await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));
                    }
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        [Fact]
        public async Task IncompleteDispose_StatePersistenceFails_RestartStillReclaimsFlatProviderBlobs()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_flat_state_failure_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_flat_state_failure");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new FailingDeleteMemoryProvider();
                var serializer = new SpillTestPayloadSerializer();
                var options = new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    LocalOffloadTargetBytes = 128 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 128 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                };
                string journalPath;

                using (var store = new SpillStore(allocator, options,
                    spillFilePath: Path.Combine(localDirectory, "first.bin"), streamName: "flat_state_failure",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await store.InitializeRemoteAsync();
                    using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                    {
                        for (long key = 1; key <= 4; key++)
                        {
                            var payload = SpillStoreTestHelpers.MakeKeyStampedPayload(key, 1, 64 * 1024);
                            tree.Write(key, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                        }
                        await store.FlushAllAsync();
                        Assert.Equal(RemoteWorkPassOutcome.Progressed,
                            await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true,
                                deletesHealthy: true, compactionHealthy: true, workerCt: CancellationToken.None));
                        provider.FailDeletes = true;
                        store.RemoteTier!.OnBeforeJournalStateWriteForTests = _ => throw new IOException("Injected state persistence failure.");
                    }
                    journalPath = store.RemoteTier!.OwnJournalPathForTests!;
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
                var oldFileIds = (await provider.GetStoredDataFileIdsAsync()).ToArray();
                Assert.NotEmpty(oldFileIds);
                Assert.True(File.Exists(journalPath));

                provider.FailDeletes = false;
                var logger = new CleanupFinishedLogger();
                using (var restarted = new SpillStore(allocator, options,
                    spillFilePath: Path.Combine(localDirectory, "second.bin"), streamName: "flat_state_failure", logger: logger,
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await restarted.InitializeRemoteAsync();
                    await logger.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(restarted.RemoteTier!.IsUploadAdmissionOpen);
                    Assert.False(File.Exists(journalPath));
                    var remainingFileIds = (await provider.GetStoredDataFileIdsAsync()).ToArray();
                    foreach (ulong oldFileId in oldFileIds)
                    {
                        Assert.DoesNotContain(oldFileId, remainingFileIds);
                    }
                }
                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        [Fact]
        public async Task IncompleteDispose_JournalRewriteWriteFailure_PreservesSweepableJournal()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_journal_write_failure_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_journal_write_failure");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new FailingDeleteMemoryProvider();
                var serializer = new SpillTestPayloadSerializer();
                string journalPath;

                using (var store = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    LocalOffloadTargetBytes = 128 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 128 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "spill.bin"), streamName: "journal_write_failure",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await store.InitializeRemoteAsync();
                    using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                    {
                        for (long key = 1; key <= 4; key++)
                        {
                            var payload = SpillStoreTestHelpers.MakeKeyStampedPayload(key, 1, 64 * 1024);
                            tree.Write(key, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                        }
                        await store.FlushAllAsync();
                        Assert.Equal(RemoteWorkPassOutcome.Progressed,
                            await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true,
                                deletesHealthy: true, compactionHealthy: true, workerCt: CancellationToken.None));
                        Assert.True(store.RemoteTier!.OffloadBlobsTotal > 0);
                        provider.FailDeletes = true;
                    }

                    journalPath = store.RemoteTier!.OwnJournalPathForTests!;
                    Assert.NotNull(journalPath);
                    var streamField = typeof(SpillRemoteTier).GetField("_ownJournalStream", BindingFlags.Instance | BindingFlags.NonPublic)!;
                    ((FileStream)streamField.GetValue(store.RemoteTier)!).Dispose();
                    streamField.SetValue(store.RemoteTier, new FailingJournalWriteStream(journalPath));
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
                Assert.NotEmpty(await provider.GetStoredDataFileIdsAsync());
                byte[] journal = File.ReadAllBytes(journalPath);
                Assert.NotEmpty(journal);
                using var payloadJson = JsonDocument.Parse(journal);
                Assert.Equal("FLOWTIDE_SPILL_REMOTE_JOURNAL", payloadJson.RootElement.GetProperty("Magic").GetString());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        [Fact]
        public async Task IncompleteDispose_AtomicStateWriteFailure_PreservesImmutableJournalForNextSweep()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_journal_state_fail_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_journal_state_fail");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new FailingDeleteMemoryProvider();
                var serializer = new SpillTestPayloadSerializer();
                string journalPath;

                using (var store = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    LocalOffloadTargetBytes = 128 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 128 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "spill.bin"), streamName: "journal_state_fail",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await store.InitializeRemoteAsync();
                    using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                    {
                        for (long key = 1; key <= 4; key++)
                        {
                            var payload = SpillStoreTestHelpers.MakeKeyStampedPayload(key, 1, 64 * 1024);
                            tree.Write(key, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                        }
                        await store.FlushAllAsync();
                        Assert.Equal(RemoteWorkPassOutcome.Progressed,
                            await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true,
                                deletesHealthy: true, compactionHealthy: true, workerCt: CancellationToken.None));
                        provider.FailDeletes = true;
                        store.RemoteTier!.OnBeforeJournalStateWriteForTests = _ => throw new IOException("Injected state file write failure.");
                    }

                    journalPath = store.RemoteTier!.OwnJournalPathForTests!;
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
                Assert.True(File.Exists(journalPath));
                Assert.False(File.Exists(journalPath + ".tmp"));
                byte[] journal = File.ReadAllBytes(journalPath);
                using (var payloadJson = JsonDocument.Parse(journal))
                {
                    Assert.Equal("FLOWTIDE_SPILL_REMOTE_JOURNAL", payloadJson.RootElement.GetProperty("Magic").GetString());
                    Assert.True(payloadJson.RootElement.GetProperty("SweepEligible").GetBoolean());
                }

                // Verify a restarted store sweeps the preserved journal and empties the flat provider cleanly.
                provider.FailDeletes = false;
                var logger = new CleanupFinishedLogger();
                using (var restarted = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    LocalOffloadTargetBytes = 128 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 128 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "spill2.bin"), streamName: "journal_state_fail", logger: logger,
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await restarted.InitializeRemoteAsync();
                    await logger.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(restarted.RemoteTier!.IsUploadAdmissionOpen);
                    Assert.False(File.Exists(journalPath));
                    Assert.False(File.Exists(journalPath + ".state"));
                    Assert.False(File.Exists(journalPath + ".ids"));
                    Assert.Empty(await provider.GetStoredDataFileIdsAsync());
                }
                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        [Fact]
        public async Task DeadJournalScan_PrefixMatchingStreamName_DoesNotMatchOrTouchPeerStreamJournal()
        {
            string streamA = SpillRemoteTier.BuildSpillStreamName("prefix_a");
            string streamAB = SpillRemoteTier.BuildSpillStreamName("prefix_a_b");
            string streamUpper = SpillRemoteTier.BuildSpillStreamName("PREFIX_A");
            string runId = SpillRemoteTier.BuildRunId();

            Assert.True(SpillRemoteTier.IsJournalFileNameForStream($"spill_remote_{streamA}_{runId}.journal", streamA));
            Assert.False(SpillRemoteTier.IsJournalFileNameForStream($"spill_remote_{streamAB}_{runId}.journal", streamA));
            Assert.False(SpillRemoteTier.IsJournalFileNameForStream($"spill_remote_{streamUpper}_{runId}.journal", streamA));
            Assert.False(SpillRemoteTier.IsJournalFileNameForStream($"spill_remote_{streamA}_not_a_runid.journal", streamA));

            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_prefix_isolation_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_prefix_isolation");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var providerA = new FailingDeleteMemoryProvider();
                using var providerAB = new FailingDeleteMemoryProvider();
                var serializer = new SpillTestPayloadSerializer();
                string peerJournalPath;

                using (var peerStore = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    RemoteStorageProvider = providerAB,
                    RemoteBlobTargetBytesForTests = 128 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "ab1.bin"), streamName: "prefix_a_b",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await peerStore.InitializeRemoteAsync();
                    using var tree = peerStore.CreateTreeHandle(SpillPlacementClass.EphemeralTree);
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 64 * 1024)), serializer));
                    await peerStore.FlushAllAsync();
                    Assert.Equal(RemoteWorkPassOutcome.Progressed,
                        await peerStore.RunRemoteOffloadPassAsync(peerStore.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                    providerAB.FailDeletes = true;
                    peerJournalPath = peerStore.RemoteTier!.OwnJournalPathForTests!;
                }

                Assert.True(File.Exists(peerJournalPath));

                // Also plant a prefix_a_b-named journal whose payload matches stream_a, so ONLY the filename filter can exclude it.
                string spoofedFilenamePath = Path.Combine(localDirectory, $"spill_remote_{streamAB}_{SpillRemoteTier.BuildRunId()}.journal");
                File.WriteAllText(spoofedFilenamePath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = streamA,
                    RunId = SpillRemoteTier.BuildRunId(),
                    ProviderTypeName = typeof(FailingDeleteMemoryProvider).FullName!,
                    BackendHint = string.Empty,
                    SweepEligible = true,
                    PendingFileIds = new ulong[] { 99 }
                }));

                // Stream "prefix_a" must not match or acquire either "prefix_a_b"-named journal.
                using (var storeA = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    RemoteStorageProvider = providerA,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "a1.bin"), streamName: "prefix_a",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await storeA.InitializeRemoteAsync();
                    Assert.True(storeA.RemoteTier!.IsUploadAdmissionOpen);
                    Assert.Equal(0, storeA.RemoteTier.PendingDeadJournalCountForTests);
                    Assert.True(File.Exists(peerJournalPath));
                    Assert.True(File.Exists(spoofedFilenamePath));
                }

                // Stream "prefix_a_b" restart still acquires and sweeps its own journal cleanly.
                providerAB.FailDeletes = false;
                var logger = new CleanupFinishedLogger();
                using (var restartedAB = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    RemoteStorageProvider = providerAB,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "ab2.bin"), streamName: "prefix_a_b", logger: logger,
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await restartedAB.InitializeRemoteAsync();
                    await logger.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(restartedAB.RemoteTier!.IsUploadAdmissionOpen);
                    Assert.False(File.Exists(peerJournalPath));
                    Assert.Empty(await providerAB.GetStoredDataFileIdsAsync());
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }

        [Fact]
        public async Task DeadJournalScan_TamperedStateCannotSpoofSweepEligibleFromLockedJournal()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_locked_identity_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                string spillStream = SpillRemoteTier.BuildSpillStreamName("locked_identity_stream");
                string deadRunId = SpillRemoteTier.BuildRunId();
                string journalPath = Path.Combine(localDirectory, $"spill_remote_{spillStream}_{deadRunId}.journal");
                File.WriteAllText(journalPath, JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = deadRunId,
                    ProviderTypeName = typeof(FailingDeleteMemoryProvider).FullName!,
                    BackendHint = string.Empty,
                    SweepEligible = false,
                    PendingFileIds = Array.Empty<ulong>()
                }));
                File.WriteAllText(journalPath + ".state", JsonSerializer.Serialize(new
                {
                    Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                    Version = 1,
                    SpillStreamName = spillStream,
                    RunId = deadRunId,
                    ProviderTypeName = typeof(FailingDeleteMemoryProvider).FullName!,
                    BackendHint = string.Empty,
                    SweepEligible = true,
                    PendingFileIds = new ulong[] { 1 }
                }));

                using var streamMemory = new StreamMemoryManager("spill_locked_identity");
                var allocator = streamMemory.CreateOperatorMemoryManager("spill");
                using var provider = new FailingDeleteMemoryProvider();
                using (var store = new SpillStore(allocator, new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    RemoteStorageProvider = provider,
                    DisableProactiveRemoteOffloadForTests = true
                }, spillFilePath: Path.Combine(localDirectory, "peer.bin"), streamName: "locked_identity_stream",
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                {
                    await store.InitializeRemoteAsync();
                    Assert.True(store.RemoteTier!.IsUploadAdmissionOpen);
                    Assert.Equal(0, store.RemoteTier.PendingDeadJournalCountForTests);
                    Assert.True(File.Exists(journalPath));
                }
                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }
    }
}
