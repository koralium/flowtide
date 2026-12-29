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
using Microsoft.Extensions.Logging;
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests.Spill;

[Collection("SpillStoreConcurrencyRace")]
public sealed class SpillRemoteJournalAdmissionTests
{
    private sealed class FailingDeleteMemoryProvider : MemoryFileProvider, IReservoirStorageProvider
    {
        public bool FailDeletes { get; set; }
        public int Writes;

        public override Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundle,
            System.IO.Pipelines.PipeReader data, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Writes);
            return base.WriteDataFileAsync(fileId, crc64, size, isBundle, data, CancellationToken.None);
        }

        public override Task DeleteDataFileAsync(ulong fileId, CancellationToken cancellationToken = default)
            => FailDeletes ? Task.FromException(new IOException("Injected delete failure.")) : base.DeleteDataFileAsync(fileId, cancellationToken);

        public new Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken cancellationToken = default)
            => FailDeletes ? Task.FromException(new IOException("Injected version delete failure.")) : base.DeleteStreamVersionAsync(streamName, streamVersion, cancellationToken);
    }

    private sealed class CleanupFinishedLogger : ILogger
    {
        public TaskCompletionSource Finished { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (formatter(state, exception).Contains("finished dead-journal cleanup", StringComparison.Ordinal))
            {
                Finished.TrySetResult();
            }
        }
    }

    [Fact]
    public async Task DisposeBeforePreUploadJournalPersistence_DoesNotStrandFlatProviderBlobOnRestart()
    {
        string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_upload_dispose_journal_{Guid.NewGuid():N}");
        Directory.CreateDirectory(localDirectory);
        try
        {
            using var memory = new StreamMemoryManager("spill_upload_dispose_journal");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            using var provider = new FailingDeleteMemoryProvider();
            var options = new SpillStoreOptions
            {
                LocalDirectory = localDirectory,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 128 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            };
            using var releaseJournal = new ManualResetEventSlim();
            using var journalHeld = new ManualResetEventSlim();
            var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var transport = new InterceptingRawFileTransport(new InMemoryFaultRawFileTransport(4096));
            var store = new SpillStore(allocator, options, spillFilePath: Path.Combine(localDirectory, "first.bin"),
                streamName: "upload_dispose_journal", transportOverride: transport);
            var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree);
            Task? offload = null;
            Task? disposing = null;
            Thread? journalHolder = null;
            string journalPath;
            try
            {
                var serializer = new SpillTestPayloadSerializer();
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 64 * 1024)), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;
                journalPath = remote.OwnJournalPathForTests!;
                var journalLock = typeof(SpillRemoteTier).GetField("_journalLock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(remote)!;
                journalHolder = new Thread(() =>
                {
                    lock (journalLock)
                    {
                        journalHeld.Set();
                        releaseJournal.Wait();
                    }
                }) { IsBackground = true };
                int gatedRead = 0;
                transport.BeforeReadHook = _ =>
                {
                    if (Interlocked.Exchange(ref gatedRead, 1) == 0)
                    {
                        journalHolder.Start();
                        if (!journalHeld.Wait(TimeSpan.FromSeconds(10)))
                        {
                            throw new TimeoutException("The journal admission gate was not acquired.");
                        }
                    }
                };
                offload = Task.Run(async () => await store.RunRemoteOffloadPassAsync(remote, emergency: true,
                    deletesHealthy: true, compactionHealthy: true, workerCt: CancellationToken.None));
                Assert.True(SpinWait.SpinUntil(() => remote.Directory.InFlightUploadBytes > 0, TimeSpan.FromSeconds(10)),
                    "Offload must reserve a remote file before it waits on journal admission.");
                Assert.Equal(0, Volatile.Read(ref provider.Writes));
                provider.FailDeletes = true;
                remote.OnBeforeJournalStateWriteForTests = _ => throw new IOException("Injected final journal-state write failure.");
                remote.OnBeforeDrainWaitForTests = () => drainEntered.TrySetResult();
                disposing = Task.Run(store.Dispose);
                await drainEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                releaseJournal.Set();
                await offload.WaitAsync(TimeSpan.FromSeconds(10));
                await disposing.WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                releaseJournal.Set();
                if (journalHolder?.IsAlive == true) journalHolder.Join(TimeSpan.FromSeconds(10));
                if (offload != null) await offload.WaitAsync(TimeSpan.FromSeconds(10));
                if (disposing != null) await disposing.WaitAsync(TimeSpan.FromSeconds(10));
                tree.Dispose();
                store.Dispose();
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
            var oldIds = (await provider.GetStoredDataFileIdsAsync()).ToArray();
            if (oldIds.Length == 0)
            {
                Assert.Equal(0, Volatile.Read(ref provider.Writes));
                return;
            }
            Assert.True(File.Exists(journalPath));
            provider.FailDeletes = false;
            var logger = new CleanupFinishedLogger();
            using (var restarted = new SpillStore(allocator, options, spillFilePath: Path.Combine(localDirectory, "second.bin"),
                streamName: "upload_dispose_journal", logger: logger, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                await restarted.InitializeRemoteAsync();
                await logger.Finished.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(restarted.RemoteTier!.IsUploadAdmissionOpen);
                Assert.False(File.Exists(journalPath));
                var remainingIds = (await provider.GetStoredDataFileIdsAsync()).ToArray();
                foreach (ulong oldId in oldIds)
                {
                    Assert.DoesNotContain(oldId, remainingIds);
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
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
