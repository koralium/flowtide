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
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using Xunit.Abstractions;

namespace FlowtideDotNet.Storage.Tests.Reservoir
{
    public class ReservoirResetTests
    {
        private class WarningCounter : ILoggerFactory, ILogger
        {
            public int Warnings { get; private set; }

            public void AddProvider(ILoggerProvider provider)
            {
            }

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public ILogger CreateLogger(string categoryName) => this;

            public void Dispose()
            {
            }

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel == LogLevel.Warning)
                {
                    Warnings++;
                }
            }
        }

        private readonly ITestOutputHelper _output;

        public ReservoirResetTests(ITestOutputHelper output)
        {
            _output = output;
        }

        private static ReservoirPersistentStorage CreateStorage(IReservoirStorageProvider provider, int interval, IReservoirStorageProvider? cache = null)
        {
            return new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = provider,
                CacheProvider = cache,
                SnapshotCheckpointInterval = interval,
                MaxFileSize = 1024
            });
        }

        private static readonly StorageInitializationMetadata Metadata = new StorageInitializationMetadata("reset-tests", NullLoggerFactory.Instance, GlobalMemoryManager.Instance);

        private static StateManagerSync<string> CreateManager(ReservoirPersistentStorage storage, ILoggerFactory? loggerFactory = null)
        {
            return new StateManagerSync<string>(new StateManagerOptions()
            {
                CachePageCount = 1000,
                MinCachePageCount = 100,
                PersistentStorage = storage
            }, loggerFactory ?? NullLoggerFactory.Instance, new Meter("reset-tests"), "reset-tests", GlobalMemoryManager.Instance);
        }

        private static ValueTask<IBPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>> CreateTree(IStateManagerClient client)
        {
            return client.GetOrCreateTree("tree", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
            {
                Comparer = new PrimitiveListComparer<long>(),
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
        }

        // S writes a bundle, L writes data files, small letters other rows
        private static IEnumerable<(long Key, long Value)> RowsOfStep(string history, int step)
        {
            var random = new Random(step * 1000 + history[step - 1]);
            int rows = char.ToUpper(history[step - 1]) == 'L' ? 500 : 1;
            for (int i = 0; i < rows; i++)
            {
                yield return (random.Next(0, 500), random.NextInt64());
            }
            yield return (-1, step);
        }

        // Goes on after the last step stored
        private static async Task WriteHistory(StateManagerSync<string> manager, string history)
        {
            await manager.InitializeAsync();
            await GoOn(manager, history);
        }

        private static async Task GoOn(StateManagerSync<string> manager, string history)
        {
            var tree = await CreateTree(manager.GetOrCreateClient("node"));
            for (int step = (int)manager.LastCompletedCheckpointVersion + 1; step <= history.Length; step++)
            {
                foreach (var row in RowsOfStep(history, step))
                {
                    await tree.Upsert(row.Key, row.Value);
                }
                await tree.Commit();
                await manager.CheckpointAsync();
                await manager.Compact();
            }
        }

        public static IEnumerable<object[]> Histories()
        {
            foreach (var history in new[] { "SSS", "LLL", "SLSL", "LSSSLSSLS" })
            {
                foreach (var interval in new[] { 1, 3, 20 })
                {
                    // Azure lists the oldest first, a disk in any order
                    yield return new object[] { history, interval, true, false };
                    yield return new object[] { history, interval, false, false };
                    yield return new object[] { history, interval, false, true };
                }
            }
        }

        private static async Task WriteHistory(IReservoirStorageProvider provider, int interval, string history, IReservoirStorageProvider? cache = null)
        {
            using var manager = CreateManager(CreateStorage(provider, interval, cache));
            await WriteHistory(manager, history);
        }

        // Starts, checks every row and returns the stored step or 0
        private static async Task<int> ReadLastStep(IReservoirStorageProvider provider, int interval, string history, IReservoirStorageProvider? cache = null)
        {
            using var manager = CreateManager(CreateStorage(provider, interval, cache));
            await manager.InitializeAsync();
            var tree = await CreateTree(manager.GetOrCreateClient("node"));
            var actual = new Dictionary<long, long>();
            using (var iterator = tree.CreateIterator())
            {
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    foreach (var row in page)
                    {
                        actual.Add(row.Key, row.Value);
                    }
                }
            }
            var lastStep = actual.TryGetValue(-1, out var value) ? (int)value : 0;
            var expected = new Dictionary<long, long>();
            for (int step = 1; step <= lastStep; step++)
            {
                foreach (var row in RowsOfStep(history, step))
                {
                    expected[row.Key] = row.Value;
                }
            }
            Assert.Equal(expected.OrderBy(x => x.Key), actual.OrderBy(x => x.Key));
            Assert.Equal(lastStep, manager.LastCompletedCheckpointVersion);
            return lastStep;
        }

        private static async Task<(ulong[] Checkpoints, ulong[] DataFiles)> ListFiles(IReservoirStorageProvider provider)
        {
            var checkpoints = await provider.ListCheckpointFilesAsync();
            var dataFiles = await provider.GetStoredDataFileIdsAsync();
            return (checkpoints.Select(x => x.Version).Order().ToArray(), dataFiles.Order().ToArray());
        }

        private static bool IsNewer(ulong fileId, int step)
        {
            return (fileId >> 63) == 1 && (fileId & ~(1UL << 63)) > (ulong)step;
        }

        // Crashes at every change of a restore, false when it is refused
        private async Task<bool> CrashAtEveryChange(Func<IReservoirStorageProvider> newDisk, string history, int interval, bool blobNames, bool newestFirst, int restoreTo, bool cached = false)
        {
            var failures = new List<string>();
            var targetDisk = new MemoryFileProvider();
            await WriteHistory(new CrashingFileProvider(targetDisk), interval, history[..restoreTo]);
            var filesAtTarget = await ListFiles(targetDisk);

            bool refused = false;
            bool crashed = true;
            for (int crashAt = 0; crashed; crashAt++)
            {
                var disk = newDisk();
                CrashingFileProvider Open() => new CrashingFileProvider(disk, blobNames, newestFirst);
                var cache = cached ? new CrashingFileProvider(new MemoryFileProvider()) : null;
                await WriteHistory(Open(), interval, history, cache);
                var filesBefore = await ListFiles(disk);

                var provider = Open();
                provider.ChangesUntilCrash = crashAt;
                using (var manager = CreateManager(CreateStorage(provider, interval, cache)))
                {
                    try
                    {
                        await manager.InitializeAsync(checkpointVersion: restoreTo);
                        Assert.False(provider.HasCrashed, "An injected crash was swallowed.");
                        crashed = false;
                    }
                    catch (IOException)
                    {
                        Assert.Equal(crashAt, provider.Changes);
                    }
                    catch (InvalidOperationException e)
                    {
                        // Only the last three checkpoints are kept complete
                        Assert.Matches("found for recovery|too old to recover", e.Message);
                        Assert.InRange(restoreTo, 1, history.Length - 3);
                        Assert.Equal(0, provider.Changes);
                        refused = true;
                        crashed = false;
                    }
                }

                // The first change decides
                int expected = refused || (crashed && crashAt == 0) ? history.Length : restoreTo;
                var lastChange = provider.Log.LastOrDefault();
                try
                {
                    Assert.Equal(expected, await ReadLastStep(Open(), interval, history, cache));
                    var (checkpoints, dataFiles) = await ListFiles(disk);
                    if (expected == history.Length)
                    {
                        Assert.Equal(filesBefore.Checkpoints, checkpoints);
                        Assert.Equal(filesBefore.DataFiles, dataFiles);
                    }
                    else
                    {
                        Assert.DoesNotContain(checkpoints, x => x > (ulong)expected);
                        Assert.Empty(dataFiles.Except(filesAtTarget.DataFiles));
                    }

                    var next = history[..expected] + "ls";
                    await WriteHistory(Open(), interval, next, cache);
                    Assert.Equal(next.Length, await ReadLastStep(Open(), interval, next, cache));
                }
                catch (Exception e)
                {
                    failures.Add($"to {restoreTo} after {crashAt} {lastChange}: {e.GetType().Name} {e.Message.ReplaceLineEndings(" ")}");
                }
            }
            foreach (var failure in failures)
            {
                _output.WriteLine(failure);
            }
            Assert.Empty(failures);
            return !refused;
        }

        [Theory]
        [MemberData(nameof(Histories))]
        public Task ACrashInAResetLeavesTheLastCheckpointOrNothing(string history, int interval, bool blobNames, bool newestFirst)
        {
            return CrashAtEveryChange(() => new MemoryFileProvider(), history, interval, blobNames, newestFirst, 0);
        }

        [Theory]
        [InlineData("SLSL", 20)]
        [InlineData("LSSSLSSLS", 3)]
        public Task ACrashInAResetWithALocalCacheLeavesTheLastCheckpointOrNothing(string history, int interval)
        {
            return CrashAtEveryChange(() => new MemoryFileProvider(), history, interval, true, false, 0, cached: true);
        }

        [Theory]
        [MemberData(nameof(Histories))]
        public async Task ACrashInARollbackLeavesACheckpointThatStarts(string history, int interval, bool blobNames, bool newestFirst)
        {
            for (int restoreTo = 1; restoreTo <= history.Length; restoreTo++)
            {
                await CrashAtEveryChange(() => new MemoryFileProvider(), history, interval, blobNames, newestFirst, restoreTo);
            }
        }

        // The data files of steps 3 and 4 are deleted
        [Fact]
        public async Task ACrashInADeepRollbackLeavesACheckpointThatStarts()
        {
            Assert.True(await CrashAtEveryChange(() => new MemoryFileProvider(), "SSLSLSSSS", 20, false, false, 2));
        }

        // Goes on with the same storage, as a stream does
        [Theory]
        [InlineData("SLSLL", 1)]
        [InlineData("LSSSLSSLS", 3)]
        [InlineData("SLSSLSS", 20)]
        // The last one is the first snapshot
        [InlineData("SSSSSSSSSSSSSSSSSSSSS", 20)]
        public async Task AStreamGoesOnAfterARollback(string history, int interval)
        {
            for (int restoreTo = 0; restoreTo <= history.Length; restoreTo++)
            {
                var files = new MemoryFileProvider();
                await WriteHistory(new CrashingFileProvider(files), interval, history);
                var next = history[..restoreTo] + "lssss";
                var provider = new CrashingFileProvider(files);
                using (var manager = CreateManager(CreateStorage(provider, interval)))
                {
                    try
                    {
                        await manager.InitializeAsync(checkpointVersion: restoreTo);
                    }
                    catch (InvalidOperationException e)
                    {
                        // Only the last three checkpoints are kept complete
                        Assert.Matches("found for recovery|too old to recover", e.Message);
                        Assert.InRange(restoreTo, 1, history.Length - 3);
                        Assert.Equal(0, provider.Changes);
                        continue;
                    }
                    await GoOn(manager, next);
                }
                Assert.Equal(next.Length, await ReadLastStep(new CrashingFileProvider(files), interval, next));
            }
        }

        [Fact]
        public async Task ARollbackWorksWhenTheSnapshotListsADeletedBundle()
        {
            var files = new MemoryFileProvider();
            using var storage = CreateStorage(new CrashingFileProvider(files), 3);
            await storage.InitializeAsync(Metadata);
            using var session = storage.CreateSession();
            var page = new byte[500];
            page[0] = 42;
            for (byte version = 1; version <= 8; version++)
            {
                if (version == 4)
                {
                    // Keeps the data file of the snapshot in use
                    await session.Write(10, new SerializableObject(page));
                }
                await session.Write(11, new SerializableObject(new byte[] { version }));
                await session.Commit();
                await storage.CheckpointAsync(new byte[] { version }, false);
                await storage.CompactAsync(0, 0);
            }
            Assert.Contains(await files.ListCheckpointFilesAsync(), x => x.Version == 4 && x.IsSnapshot);
            Assert.DoesNotContain((1UL << 63) | 3, await files.GetStoredDataFileIdsAsync());

            await storage.InitializeAsync(Metadata);
            await storage.RecoverAsync(4);
            Assert.Equal(new byte[] { 4 }, (await session.Read(1)).ToArray());
            Assert.Equal(page, (await session.Read(10)).ToArray());
            Assert.Equal(new byte[] { 4 }, (await session.Read(11)).ToArray());
        }

        [Theory]
        [InlineData(0)]
        [InlineData(2)]
        public async Task ACrashInTheStartAfterACrashFinishesTheRestore(int restoreTo)
        {
            for (int first = 1; ; first++)
            {
                bool secondCrashed = true;
                for (int second = 0; secondCrashed; second++)
                {
                    var files = new MemoryFileProvider();
                    await WriteHistory(new CrashingFileProvider(files), 20, "SLSL");
                    var provider = new CrashingFileProvider(files) { ChangesUntilCrash = first };
                    using (var manager = CreateManager(CreateStorage(provider, 20)))
                    {
                        try
                        {
                            await manager.InitializeAsync(checkpointVersion: restoreTo);
                            Assert.False(provider.HasCrashed, "An injected crash was swallowed.");
                            return;
                        }
                        catch (IOException)
                        {
                        }
                    }
                    provider = new CrashingFileProvider(files) { ChangesUntilCrash = second };
                    using (var manager = CreateManager(CreateStorage(provider, 20)))
                    {
                        try
                        {
                            await manager.InitializeAsync();
                            Assert.False(provider.HasCrashed, "An injected crash was swallowed.");
                            secondCrashed = false;
                        }
                        catch (IOException)
                        {
                        }
                    }
                    Assert.Equal(restoreTo, await ReadLastStep(new CrashingFileProvider(files), 20, "SLSL"));
                    Assert.DoesNotContain((await ListFiles(files)).DataFiles, x => IsNewer(x, restoreTo));
                }
            }
        }

        [Fact]
        public async Task ARollbackToACheckpointWithoutItsDataFilesDeletesNothing()
        {
            var files = new MemoryFileProvider();
            await WriteHistory(new CrashingFileProvider(files), 20, "LLLLLL");
            var before = await ListFiles(files);
            using (var manager = CreateManager(CreateStorage(new CrashingFileProvider(files), 20)))
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => manager.InitializeAsync(checkpointVersion: 1));
            }
            var after = await ListFiles(files);
            Assert.Equal(before.Checkpoints, after.Checkpoints);
            Assert.Equal(before.DataFiles, after.DataFiles);
            Assert.Equal(6, await ReadLastStep(new CrashingFileProvider(files), 20, "LLLLLL"));
        }

        [Theory]
        [InlineData(3L)]
        [InlineData(2L)]
        public async Task ARecoveryAfterAFailedRollbackReadsItsOwnVersion(long version)
        {
            var provider = new CrashingFileProvider(new MemoryFileProvider());
            using var storage = CreateStorage(provider, 20);
            await storage.InitializeAsync(Metadata);
            for (byte i = 1; i <= 3; i++)
            {
                await storage.CheckpointAsync(new byte[] { i }, false);
            }
            await storage.InitializeAsync(Metadata);
            provider.FailNextChange = true;
            await Assert.ThrowsAsync<IOException>(async () => await storage.RecoverAsync(2));

            await storage.RecoverAsync(version);
            Assert.True(storage.TryGetValue(1, out var metadata));
            Assert.Equal(new byte[] { (byte)version }, metadata!.Value.ToArray());
            Assert.Equal(version + 1, storage.CurrentVersion);
        }

        [Fact]
        public async Task ARefusedRollbackKeepsTheCheckpointsInTheRegistry()
        {
            var files = new MemoryFileProvider();
            using (var storage = CreateStorage(new CrashingFileProvider(files), 20))
            {
                await storage.InitializeAsync(Metadata);
                await storage.CheckpointAsync(new byte[] { 1 }, false);
                await storage.CheckpointAsync(new byte[] { 2 }, false);
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await storage.RecoverAsync(0));
                await storage.RecoverAsync(2);
                await storage.CheckpointAsync(new byte[] { 3 }, false);
            }

            using var restarted = CreateStorage(new CrashingFileProvider(files), 20);
            await restarted.InitializeAsync(Metadata);
            await restarted.RecoverAsync(2);
            Assert.True(restarted.TryGetValue(1, out var metadata));
            Assert.Equal(new byte[] { 2 }, metadata!.Value.ToArray());
        }

        [Fact]
        public async Task AFailedResetForgetsThePagesOfASession()
        {
            var provider = new CrashingFileProvider(new MemoryFileProvider());
            using var storage = CreateStorage(provider, 20);
            await storage.InitializeAsync(Metadata);
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            using var session = storage.CreateSession();
            await session.Write(10, new SerializableObject(new byte[] { 10 }));
            await session.Commit();
            await session.Write(11, new SerializableObject(new byte[] { 11 }));
            await storage.Write(5, new byte[] { 5 });
            provider.FailNextChange = true;
            await Assert.ThrowsAsync<IOException>(async () => await storage.ResetAsync());
            Assert.False(storage.IsStored(10));
            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(async () => await session.Read(10));
            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(async () => await session.Read(11));
            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(async () => await session.Read(10));
            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(async () => await session.Read(11));
            Assert.False(storage.TryGetValue(5, out _));
        }

        [Fact]
        public async Task AResetForgetsAnAdminWrite()
        {
            using var storage = CreateStorage(new CrashingFileProvider(new MemoryFileProvider()), 20);
            await storage.InitializeAsync(Metadata);
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            await storage.Write(5, new byte[] { 5 });
            await storage.ResetAsync();
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            Assert.False(storage.TryGetValue(5, out _));
        }

        [Theory]
        [InlineData(0)]
        [InlineData(7)]
        public async Task ACrashOnLocalDiskLeavesACheckpointThatStarts(int restoreTo)
        {
            var root = Path.Join(Path.GetTempPath(), "flowtide-reset-tests", Guid.NewGuid().ToString("N"));
            int disks = 0;
            try
            {
                await CrashAtEveryChange(() => new LocalDiskProvider(Path.Join(root, (disks++).ToString())), "LSSSLSSLS", 3, false, false, restoreTo);
            }
            finally
            {
                if (Directory.Exists(root))
                {
                    Directory.Delete(root, true);
                }
            }
        }

        [Theory]
        [InlineData("SS", 0)]
        [InlineData("LL", 0)]
        [InlineData("SLS", 2)]
        public async Task ATornWriteInARestoreLeavesTheLastCheckpointOrTheTarget(string history, int restoreTo)
        {
            var steps = new List<int>();
            int size = int.MaxValue;
            for (int written = 0; written <= size; written++)
            {
                var files = new MemoryFileProvider();
                await WriteHistory(new CrashingFileProvider(files), 20, history);
                var provider = new CrashingFileProvider(files) { CheckpointBytesUntilCrash = written };
                using (var manager = CreateManager(CreateStorage(provider, 20)))
                {
                    await Assert.ThrowsAsync<IOException>(() => manager.InitializeAsync(checkpointVersion: restoreTo));
                }
                size = provider.LastCheckpointFileSize;
                steps.Add(await ReadLastStep(new CrashingFileProvider(files), 20, history));
            }
            Assert.All(steps, step => Assert.True(step == restoreTo || step == history.Length));
            Assert.Equal(history.Length, steps[0]);
            Assert.Equal(restoreTo, steps[^1]);
        }

        [Fact]
        public async Task AResetWithoutFileListingStartsEmpty()
        {
            var files = new MemoryFileProvider();
            CrashingFileProvider Open() => new CrashingFileProvider(files) { SupportsFileListing = false };
            await WriteHistory(Open(), 20, "LSL");
            Assert.Equal(3, await ReadLastStep(Open(), 20, "LSL"));

            var crashing = Open();
            crashing.ChangesUntilCrash = 0;
            using (var manager = CreateManager(CreateStorage(crashing, 20)))
            {
                await Assert.ThrowsAsync<IOException>(() => manager.InitializeAsync(checkpointVersion: 0));
            }
            Assert.Equal(3, await ReadLastStep(Open(), 20, "LSL"));

            var logger = new WarningCounter();
            using (var manager = CreateManager(CreateStorage(Open(), 20), logger))
            {
                await manager.InitializeAsync(checkpointVersion: 0);
            }
            Assert.Equal(1, logger.Warnings);
            Assert.Equal(0, await ReadLastStep(Open(), 20, "LSL"));
        }

        [Fact]
        public async Task ANewStreamWithoutFileListingLogsNoWarning()
        {
            var logger = new WarningCounter();
            using var manager = CreateManager(CreateStorage(new CrashingFileProvider(new MemoryFileProvider()) { SupportsFileListing = false }, 20), logger);
            await manager.InitializeAsync();
            Assert.Equal(0, logger.Warnings);
        }

        [Fact]
        public async Task AResetWithoutFileListingEmptiesTheLocalCache()
        {
            var files = new MemoryFileProvider();
            var cacheFiles = new MemoryFileProvider();
            CrashingFileProvider Open() => new CrashingFileProvider(files) { SupportsFileListing = false };
            CrashingFileProvider OpenCache() => new CrashingFileProvider(cacheFiles);
            await WriteHistory(Open(), 20, "LL", OpenCache());
            Assert.NotEmpty((await ListFiles(cacheFiles)).DataFiles);

            var storage = CreateStorage(Open(), 20, OpenCache());
            using (var manager = CreateManager(storage))
            {
                await manager.InitializeAsync(checkpointVersion: 0);
                Assert.Equal(0, storage.CacheProvider!.CurrentSize);
                Assert.Empty((await ListFiles(cacheFiles)).DataFiles);
            }
            await WriteHistory(Open(), 20, "ll", OpenCache());
            Assert.Equal(2, await ReadLastStep(Open(), 20, "ll", OpenCache()));
        }

        [Fact]
        public async Task DataFilesWithoutACheckpointAreDeletedAtAStart()
        {
            var files = new MemoryFileProvider();
            files.SetFileData(0, new byte[] { 1, 2, 3 });
            files.SetFileData(5, new byte[] { 1, 2, 3 });
            Assert.Equal(0, await ReadLastStep(new CrashingFileProvider(files), 20, ""));
            Assert.Empty((await ListFiles(files)).DataFiles);
        }

        [Theory]
        [InlineData(null)]
        [InlineData(2)]
        [InlineData(1)]
        public async Task FilesWrittenAfterTheRecoveredCheckpointAreDeleted(int? restoreTo)
        {
            var files = new MemoryFileProvider();
            await WriteHistory(new CrashingFileProvider(files), 20, "LLL"[..(restoreTo ?? 3)]);
            var expected = await ListFiles(files);

            files = new MemoryFileProvider();
            var storage = CreateStorage(new CrashingFileProvider(files), 20);
            using var manager = CreateManager(storage);
            await WriteHistory(manager, "LLL");
            int filesBefore = (await ListFiles(files)).DataFiles.Length;
            using var session = storage.CreateSession();
            for (int i = 0; i < 3; i++)
            {
                await session.Write(1000 + i, new SerializableObject(new byte[2000]));
            }
            await session.Commit();
            // Written in the background, nothing more is written after these
            await WaitUntil(async () => (await ListFiles(files)).DataFiles.Length == filesBefore + 3);

            using var restarted = CreateManager(CreateStorage(new CrashingFileProvider(files), 20));
            await restarted.InitializeAsync(checkpointVersion: restoreTo);
            var (checkpoints, dataFiles) = await ListFiles(files);
            Assert.Equal(expected.Checkpoints, checkpoints);
            Assert.Equal(expected.DataFiles, dataFiles);
        }

        [Fact]
        public async Task AResetWaitsForADownloadToTheLocalCache()
        {
            var files = new MemoryFileProvider();
            await WriteHistory(new CrashingFileProvider(files), 20, "LL");

            var cacheFiles = new MemoryFileProvider();
            var provider = new CrashingFileProvider(files);
            using var storage = CreateStorage(provider, 20, cacheFiles);
            await storage.InitializeAsync(Metadata);

            var reading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var goOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            provider.BeforeReadDataFile = () =>
            {
                reading.TrySetResult();
                return goOn.Task;
            };
            var read = Task.Run(() => storage.TryGetValue(1, out _));
            await reading.Task.WaitAsync(TimeSpan.FromSeconds(20));

            // A reset that does not wait is done here
            var reset = storage.ResetAsync().AsTask();
            bool waits = !reset.IsCompleted;
            int changesDuringTheDownload = provider.Changes;
            // Before any assert, a dispose waits for the download too
            goOn.SetResult();
            await reset.WaitAsync(TimeSpan.FromSeconds(20));
            Assert.True(waits);
            Assert.Equal(0, changesDuringTheDownload);
            // Downloaded, but the reset deleted the page
            await Assert.ThrowsAsync<InvalidOperationException>(() => read.WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.Empty((await ListFiles(cacheFiles)).DataFiles);
            Assert.Empty((await ListFiles(files)).DataFiles);

            // The new files have the ids of the old
            provider.BeforeReadDataFile = null;
            using var session = storage.CreateSession();
            var page = new byte[2000];
            page[0] = 42;
            await session.Write(1000, new SerializableObject(page));
            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            Assert.Contains(0UL, (await ListFiles(files)).DataFiles);
            Assert.Equal(page, (await session.Read(1000)).ToArray());
        }

        private static async Task WaitUntil(Func<Task<bool>> condition)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            while (!await condition())
            {
                await Task.Delay(10, timeout.Token);
            }
        }
    }
}
