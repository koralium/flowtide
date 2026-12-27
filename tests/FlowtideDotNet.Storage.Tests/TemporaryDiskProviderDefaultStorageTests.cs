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
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Text;

namespace FlowtideDotNet.Storage.Tests
{
    public class TemporaryDiskProviderDefaultStorageTests
    {
        [Fact]
        public async Task ReadDataFileAbove64KBDoesNotDeadlock()
        {
            var root = Path.Combine(Path.GetTempPath(), $"tdp-deadlock-{Guid.NewGuid():N}");
            var provider = new TemporaryDiskProvider(root);
            await provider.InitializeAsync(new StorageProviderContext("stream", "v1", GlobalMemoryManager.Instance));
            try
            {
                var payload = new byte[128 * 1024];
                Array.Fill(payload, (byte)0x5A);
                await provider.WriteDataFileAsync(1, 0, payload.Length, false, PipeReader.Create(new ReadOnlySequence<byte>(payload)));

                // A read above 64 KB must return its reader
                var reader = await provider.ReadDataFileAsync(1, payload.Length).WaitAsync(TimeSpan.FromSeconds(2));
                var read = await reader.ReadAtLeastAsync(payload.Length);
                Assert.Equal(payload.Length, read.Buffer.Length);
                await reader.CompleteAsync();
                provider.Dispose();
            }
            finally
            {
                if (Directory.Exists(root))
                {
                    Directory.Delete(root, true);
                }
            }
        }

        [Fact]
        public async Task ListDataFilesAboveVersionIgnoresCheckpointFiles()
        {
            var root = Path.Combine(Path.GetTempPath(), $"tdp-list-{Guid.NewGuid():N}");
            using var provider = new TemporaryDiskProvider(root);
            await provider.InitializeAsync(new StorageProviderContext("stream", "v1", GlobalMemoryManager.Instance));
            try
            {
                await provider.WriteDataFileAsync(1, 0, 4, false, PipeReader.Create(new ReadOnlySequence<byte>(new byte[4])));
                await provider.WriteCheckpointFileAsync(new CheckpointId(1, false), PipeReader.Create(new ReadOnlySequence<byte>(new byte[4])));

                // Checkpoint directory starts with data directory prefix and throws FormatException
                var ids = (await provider.ListDataFilesAboveVersionAsync(0)).ToList();
                Assert.Equal(new ulong[] { 1 }, ids);
            }
            finally
            {
                provider.Dispose();
                if (Directory.Exists(root))
                {
                    Directory.Delete(root, true);
                }
            }
        }

        [Fact]
        public async Task TwoStreamsWithSameNameOnDefaultStorageDoNotCollide()
        {
            var streamName = $"same-name-{Guid.NewGuid():N}";
            var tempA = Path.Combine(Path.GetTempPath(), $"tdp-same-a-{Guid.NewGuid():N}");
            var tempB = Path.Combine(Path.GetTempPath(), $"tdp-same-b-{Guid.NewGuid():N}");
            using var meterA = new Meter(streamName + "-a");
            using var meterB = new Meter(streamName + "-b");
            using var managerA = new StateManagerSync<object>(
                new StateManagerOptions { TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempA } },
                NullLoggerFactory.Instance, meterA, streamName, GlobalMemoryManager.Instance);
            using var managerB = new StateManagerSync<object>(
                new StateManagerOptions { TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempB } },
                NullLoggerFactory.Instance, meterB, streamName, GlobalMemoryManager.Instance);

            try
            {
                await managerA.InitializeAsync();
                await managerA.CheckpointAsync();
                // Both open ./data/temporaryState/{streamName}/default/dataFile_*.data with FileShare.None
                await managerB.InitializeAsync();
                await managerB.CheckpointAsync();
                Assert.True(managerA.Initialized);
                Assert.True(managerB.Initialized);
            }
            finally
            {
                managerA.Dispose();
                managerB.Dispose();
                var defaultDir = Path.Combine(StateManagerSync.DefaultStorageDirectory, streamName);
                if (Directory.Exists(defaultDir))
                {
                    Directory.Delete(defaultDir, true);
                }
                if (Directory.Exists(tempA))
                {
                    Directory.Delete(tempA, true);
                }
                if (Directory.Exists(tempB))
                {
                    Directory.Delete(tempB, true);
                }
            }
        }

        [Fact]
        public async Task OverwritingStreamMetadataWithShorterPayloadTruncatesTrailingBytes()
        {
            var root = Path.Combine(Path.GetTempPath(), $"tdp-trunc-{Guid.NewGuid():N}");
            using var provider = new TemporaryDiskProvider(root);
            await provider.InitializeAsync(new StorageProviderContext("stream", "v1", GlobalMemoryManager.Instance));
            try
            {
                var longBytes = Encoding.UTF8.GetBytes(new string('A', 200));
                var shortBytes = Encoding.UTF8.GetBytes("{\"ok\":true}");
                await provider.WriteStreamsMetadataFileAsync("stream", PipeReader.Create(new ReadOnlySequence<byte>(longBytes)));
                await provider.WriteStreamsMetadataFileAsync("stream", PipeReader.Create(new ReadOnlySequence<byte>(shortBytes)));

                var reader = await provider.ReadStreamsMetadataFileAsync("stream");
                Assert.NotNull(reader);
                ReadResult result;
                do
                {
                    result = await reader!.ReadAsync();
                    reader.AdvanceTo(result.Buffer.Start, result.Buffer.End);
                } while (!result.IsCompleted);
                var text = Encoding.UTF8.GetString(result.Buffer.ToArray());
                await reader.CompleteAsync();

                Assert.Equal("{\"ok\":true}", text);
            }
            finally
            {
                provider.Dispose();
                if (Directory.Exists(root))
                {
                    Directory.Delete(root, true);
                }
            }
        }

        [Fact]
        public async Task DefaultStorageRestartWithCheckpointVersionAfterDisposeStartsEmpty()
        {
            var streamName = $"restart-after-dispose-{Guid.NewGuid():N}";
            var tempDir = Path.Combine(Path.GetTempPath(), $"tdp-rad-{Guid.NewGuid():N}");
            using var meter = new Meter(streamName);
            using var manager = new StateManagerSync<object>(
                new StateManagerOptions { TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir } },
                NullLoggerFactory.Instance, meter, streamName, GlobalMemoryManager.Instance);

            try
            {
                await manager.InitializeAsync();
                await manager.CheckpointAsync();
                var completed = manager.LastCompletedCheckpointVersion;
                Assert.Equal(1, completed);

                manager.Dispose();
                // No files after Dispose: a restart must start empty
                await manager.InitializeAsync(checkpointVersion: completed);
                Assert.Equal(0, manager.LastCompletedCheckpointVersion);
            }
            finally
            {
                manager.Dispose();
                var defaultDir = Path.Combine(StateManagerSync.DefaultStorageDirectory, streamName);
                if (Directory.Exists(defaultDir))
                {
                    Directory.Delete(defaultDir, true);
                }
                if (Directory.Exists(tempDir))
                {
                    Directory.Delete(tempDir, true);
                }
            }
        }

        [Fact]
        public async Task DisposingDefaultStorageRemovesCreatedDirectories()
        {
            var streamName = $"dir-leak-{Guid.NewGuid():N}";
            var tempDir = Path.Combine(Path.GetTempPath(), $"tdp-dirleak-{Guid.NewGuid():N}");
            using var meter = new Meter(streamName);
            using var manager = new StateManagerSync<object>(
                new StateManagerOptions { TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir } },
                NullLoggerFactory.Instance, meter, streamName, GlobalMemoryManager.Instance);

            string streamDir = "";
            try
            {
                await manager.InitializeAsync();
                await manager.CheckpointAsync();
                // The provider keeps its files in a folder of its own
                var storage = typeof(StateManagerSync).GetField("m_persistentStorage", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(manager)!;
                var provider = storage.GetType().GetField("_fileProvider", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(storage)!;
                var temporary = provider as FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk.TemporaryDiskProvider
                    ?? (FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk.TemporaryDiskProvider)provider.GetType().GetField("_internalProvider", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(provider)!;
                streamDir = temporary.RootDirectory;
                Assert.True(Directory.Exists(streamDir));

                manager.Dispose();
                Assert.False(Directory.Exists(streamDir));
            }
            finally
            {
                if (Directory.Exists(streamDir))
                {
                    Directory.Delete(streamDir, true);
                }
                if (Directory.Exists(tempDir))
                {
                    Directory.Delete(tempDir, true);
                }
            }
        }

        [Fact]
        public void ANewProviderRemovesOldEmptyFoldersAndLeavesTheRest()
        {
            var directory = Path.Combine(Path.GetTempPath(), $"tdp-sweep-{Guid.NewGuid():N}");
            try
            {
                // What a process that died long ago left: folders, no files
                var abandoned = Path.Combine(directory, Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(Path.Combine(abandoned, "stream", "default", "checkpoints"));
                Directory.SetLastWriteTimeUtc(abandoned, DateTime.UtcNow.AddDays(-2));
                var young = Path.Combine(directory, Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(young);
                var withFile = Path.Combine(directory, Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(withFile);
                File.WriteAllText(Path.Combine(withFile, "kept.data"), "x");
                Directory.SetLastWriteTimeUtc(withFile, DateTime.UtcNow.AddDays(-2));
                var notOurs = Path.Combine(directory, "users-own-folder");
                Directory.CreateDirectory(notOurs);
                Directory.SetLastWriteTimeUtc(notOurs, DateTime.UtcNow.AddDays(-2));

                using var provider = new FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk.TemporaryDiskProvider(directory);

                Assert.False(Directory.Exists(abandoned));
                Assert.True(Directory.Exists(young));
                Assert.True(Directory.Exists(withFile));
                Assert.True(Directory.Exists(notOurs));
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        [Fact]
        public async Task AFailedOverwriteKeepsTheFileThatWasThere()
        {
            var directory = Path.Combine(Path.GetTempPath(), $"tdp-overwrite-{Guid.NewGuid():N}");
            using var provider = new FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk.TemporaryDiskProvider(directory);
            try
            {
                var first = new byte[] { 1, 2, 3, 4 };
                await provider.WriteStreamsMetadataFileAsync("s", System.IO.Pipelines.PipeReader.Create(new System.Buffers.ReadOnlySequence<byte>(first)));

                var failing = new System.IO.Pipelines.Pipe();
                await failing.Writer.WriteAsync(new byte[] { 9, 9 });
                failing.Writer.Complete(new IOException("the copy failed"));
                await Assert.ThrowsAsync<IOException>(() => provider.WriteStreamsMetadataFileAsync("s", failing.Reader));

                var reader = await provider.ReadStreamsMetadataFileAsync("s");
                Assert.NotNull(reader);
                var read = await reader!.ReadAtLeastAsync(first.Length);
                Assert.Equal(first, System.Buffers.BuffersExtensions.ToArray(read.Buffer));
            }
            finally
            {
                provider.Dispose();
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        [Fact]
        public async Task AWriteThatOutlivesADisposeIsNotKept()
        {
            var directory = Path.Combine(Path.GetTempPath(), $"tdp-dispose-{Guid.NewGuid():N}");
            var provider = new FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk.TemporaryDiskProvider(directory);
            try
            {
                var gated = new System.IO.Pipelines.Pipe();
                var write = provider.WriteDataFileAsync(7, 0, 4, false, gated.Reader);
                await gated.Writer.WriteAsync(new byte[] { 1, 2 });

                provider.Dispose();
                await gated.Writer.WriteAsync(new byte[] { 3, 4 });
                gated.Writer.Complete();

                await Assert.ThrowsAsync<ObjectDisposedException>(() => write);
                Assert.Empty(await provider.GetStoredDataFileIdsAsync());
            }
            finally
            {
                provider.Dispose();
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }
    }
}
