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
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.Metrics;
using System.Reflection;
using Xunit;

namespace FlowtideDotNet.Storage.Tests
{
    public class CodecWorkspacePoolTests
    {
        private sealed class RawBytesPage : TestPage
        {
            public byte[] Data { get; }
            public RawBytesPage(byte[] data) : base(data.Length) => Data = data;
        }

        private sealed class RawBytesPageSerializer : IStateSerializer<RawBytesPage>
        {
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void ClearTemporaryAllocations() { }
            public RawBytesPage Deserialize(ReadOnlySequence<byte> bytes, int length) => new RawBytesPage(bytes.ToArray());
            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);
            public void Dispose() { }
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void Serialize(in IBufferWriter<byte> bufferWriter, in RawBytesPage value)
            {
                var span = bufferWriter.GetSpan(value.Data.Length);
                value.Data.CopyTo(span);
                bufferWriter.Advance(value.Data.Length);
            }
            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(bufferWriter, (RawBytesPage)value);
        }

        [Fact]
        public async Task SharedPoolReusesBoundedWorkspacesAcrossManyTreesAndTrimsOnIdle()
        {
            const int treeCount = 100;
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_w3c_{Guid.NewGuid():N}");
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
                        CompressionMethod = CompressionMethod.Page,
                        CompressionLevel = 3
                    }
                };

                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter("w3c_test"), "w3c", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var mgrClient = manager.GetOrCreateClient("op");
                var trees = new List<IBPlusTree<long, int, ListKeyContainer<long>, ListValueContainer<int>>>(treeCount);
                for (int i = 0; i < treeCount; i++)
                {
                    var tree = await mgrClient.GetOrCreateTree($"t_{i}", new BPlusTreeOptions<long, int, ListKeyContainer<long>, ListValueContainer<int>>
                    {
                        Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                        KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });
                    await tree.Upsert(i, i * 10);
                    trees.Add(tree);
                }

                // Evict all 100 trees (encodes all 100 trees through Zstd) and read back (decodes all 100 trees).
                await manager.CacheTable.ForceCleanup();
                for (int i = 0; i < treeCount; i++)
                {
                    var (found, val) = await trees[i].GetValue(i);
                    Assert.True(found);
                    Assert.Equal(i * 10, val);
                }

                // Shared pool holds far fewer slots than 100 trees (bounded by pool slot array).
                Assert.InRange(manager.CodecWorkspacePool.ActiveSlotCountForTests, 1, manager.CodecWorkspacePool.SlotCountForTests);
                Assert.True(manager.CodecWorkspacePool.ActiveSlotCountForTests < treeCount);
                Assert.True(manager.CodecWorkspacePool.CurrentBytes <= manager.CodecWorkspacePool.BudgetBytes);

                // Verify idle deep clean via S3FifoTableSync trims shared codec pool (empty-cache and populated-cache paths tested below).
                manager.CodecWorkspacePool.TrimIdle();
                Assert.Equal(0, manager.CodecWorkspacePool.ActiveSlotCountForTests);
                Assert.Equal(0, manager.CodecWorkspacePool.CurrentBytes);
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

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task S3FifoIdleDeepCleanTrimsSharedCodecPool(bool emptyCache)
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_idle_trim_{emptyCache}_{Guid.NewGuid():N}");
            try
            {
                var time = new FakeTimeProvider();
                var options = new StateManagerOptions
                {
                    PersistentStorage = storage,
                    CachePageCount = emptyCache ? 0 : 100,
                    MinCachePageCount = 0,
                    TimeProvider = time,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir },
                    SerializeOptions = new StateSerializeOptions
                    {
                        CompressionType = CompressionType.Zstd,
                        CompressionMethod = CompressionMethod.Page
                    }
                };

                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter($"idle_trim_{emptyCache}"), "idle_trim", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var serializer = new CompressedStateSerializer<RawBytesPage>(
                    new RawBytesPageSerializer(), 3, GlobalMemoryManager.Instance, manager.CodecWorkspacePool, options.SpillStoreOptions.MaxRecordBytes);
                var client = await manager.CreateClientAsync<RawBytesPage, EmptyMetadata>(
                    "c1", new StateClientOptions<RawBytesPage> { ValueSerializer = serializer }, GlobalMemoryManager.Instance);

                var key = client.GetNewPageId();
                client.AddOrUpdate(key, new RawBytesPage(new byte[512]));

                if (emptyCache)
                {
                    // CachePageCount=0 evicts the page, populating a Zstd codec slot and leaving cache empty.
                    await manager.CacheTable.ForceCleanup();
                    Assert.Equal(0, manager.CacheTable.Count);
                }
                else
                {
                    // Populate a Zstd codec slot directly via Commit while keeping a clean cached page resident.
                    await client.Commit();
                    await manager.CheckpointAsync();
                    Assert.Equal(1, manager.CacheTable.Count);
                }

                Assert.True(manager.CodecWorkspacePool.ActiveSlotCountForTests > 0);
                Assert.True(manager.CodecWorkspacePool.CurrentBytes > 0);

                // Observe the post-commit hit baseline, then advance 10 s without hits to trigger idle deep clean.
                await manager.CacheTable.ForceCleanup();
                time.Advance(TimeSpan.FromSeconds(10));
                await manager.CacheTable.ForceCleanup();

                Assert.Equal(0, manager.CodecWorkspacePool.ActiveSlotCountForTests);
                Assert.Equal(0, manager.CodecWorkspacePool.CurrentBytes);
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
        public void ExhaustedPoolDeclinesTemporarySpillAndAllowsRequiredOutOfBudget()
        {
            long budget = CodecWorkspacePool.EstimatedContextBytes; // Room for exactly 1 pooled slot; one-off budget is 1/4 (< 1 context).
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: budget,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 2);

            using var first = pool.Acquire(compressionLevel: 3, declinable: true);
            Assert.False(first.IsOneOff);
            Assert.False(first.IsOutOfBudget);

            // Second declinable acquisition sees transient lease in flight -> temporary decline.
            Assert.Throws<SpillAdmissionDeclinedException>(() => pool.Acquire(compressionLevel: 3, declinable: true));

            // Required (non-declinable) acquisition succeeds out of budget and records metrics.
            using (var required = pool.Acquire(compressionLevel: 3, declinable: false))
            {
                Assert.True(required.IsOutOfBudget);
                Assert.Equal(1, pool.OutOfBudgetCount);
                Assert.True(pool.OutOfBudgetBytes >= CodecWorkspacePool.EstimatedContextBytes);
            }

            // Releasing first lease lets the next declinable acquisition succeed cleanly.
            first.Dispose();
            using var reused = pool.Acquire(compressionLevel: 3, declinable: true);
            Assert.False(reused.IsOutOfBudget);
        }

        [Fact]
        public void DisposingStaleLeaseCopyDoesNotReleaseNextHoldersWorkspace()
        {
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: CodecWorkspacePool.EstimatedContextBytes,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);

            var first = pool.Acquire(compressionLevel: 3, declinable: true);
            var staleCopy = first;
            first.Dispose();

            using var second = pool.Acquire(compressionLevel: 3, declinable: true);
            second.BufferWriter.GetSpan(32);
            second.BufferWriter.Advance(32);

            staleCopy.Dispose();

            Assert.Equal(32, second.BufferWriter.WrittenCount);
            Assert.Throws<SpillAdmissionDeclinedException>(() => pool.Acquire(compressionLevel: 3, declinable: true));
        }

        [Fact]
        public void CopiedOneOffAndOutOfBudgetLeasesDoNotDoubleSubtractBytes()
        {
            using (var zeroPool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: 0,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0))
            {
                var original = zeroPool.Acquire(compressionLevel: 3, declinable: false);
                var copy = original;
                original.Dispose();
                copy.Dispose();
                Assert.Equal(0, zeroPool.CurrentBytes);
            }

            long budget = 4 * CodecWorkspacePool.EstimatedContextBytes;
            using (var oneOffPool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: budget,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 1))
            {
                using var l0 = oneOffPool.Acquire(3, declinable: true);
                using var l1 = oneOffPool.Acquire(3, declinable: true);
                using var l2 = oneOffPool.Acquire(3, declinable: true);
                using var l3 = oneOffPool.Acquire(3, declinable: true);

                var original = oneOffPool.Acquire(3, declinable: true);
                Assert.True(original.IsOneOff);
                var copy = original;
                original.Dispose();
                copy.Dispose();

                Assert.Equal(budget, oneOffPool.CurrentBytes);
            }
        }

        [Fact]
        public void DeclinableAcquireDuringWorkspaceDisposalDeclinesInsteadOfFailing()
        {
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: CodecWorkspacePool.EstimatedContextBytes,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);

            typeof(CodecWorkspacePool).GetField("_pooledBytes", BindingFlags.Instance | BindingFlags.NonPublic)!
                .SetValue(pool, CodecWorkspacePool.EstimatedContextBytes);

            Assert.Throws<SpillAdmissionDeclinedException>(() =>
            {
                var lease = pool.Acquire(compressionLevel: 3, declinable: true);
                lease.Dispose();
            });
        }

        [Fact]
        public void ReturnAfterPoolDisposeDisposesNativeWorkspaceCleanly()
        {
            var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: CodecWorkspacePool.MinRetainableWorkspaceBytes,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);

            var lease = pool.Acquire(compressionLevel: 3, declinable: true);
            var compressor = lease.Compressor;
            // Force native Zstd contexts to initialize before pool disposal.
            Span<byte> dest = stackalloc byte[256];
            compressor.Wrap(new byte[32], dest);
            Assert.True(compressor.NativeBytes > 0);

            pool.Dispose();
            // Slot stays leased while in flight; returning it after Dispose must free the native context and zero bytes.
            Assert.Equal(1, pool.ActiveSlotCountForTests);
            lease.Dispose();

            Assert.Equal(0, pool.ActiveSlotCountForTests);
            Assert.Equal(0, pool.CurrentBytes);
            Assert.Equal(0, compressor.NativeBytes);
        }

        [Fact]
        public void ReturnRacingDisposeBeforeIdlePublishDisposesNativeWorkspaceCleanly()
        {
            var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: CodecWorkspacePool.MinRetainableWorkspaceBytes,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);

            var lease = pool.Acquire(compressionLevel: 3, declinable: true);
            var compressor = lease.Compressor;
            Span<byte> dest = stackalloc byte[256];
            compressor.Wrap(new byte[32], dest);
            Assert.True(compressor.NativeBytes > 0);

            // Trigger Dispose() between Return's pre-publication _disposed check and idle publication so only the post-publication check catches it.
            pool.BeforePublishIdleHookForTests = () => pool.Dispose();
            lease.Dispose();

            Assert.Equal(0, pool.ActiveSlotCountForTests);
            Assert.Equal(0, pool.CurrentBytes);
            Assert.Equal(0, compressor.NativeBytes);
        }

        [Fact]
        public void ZeroBudgetThrowsPermanentCapacityExceptionForDeclinableAndFallsBackForRequired()
        {
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: 0,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);

            // Nothing transient held and budget cannot hold even one workspace -> permanent capacity failure.
            Assert.Throws<SpillCapacityException>(() => pool.Acquire(compressionLevel: 3, declinable: true));

            // Non-declinable operations still proceed out-of-budget.
            using var required = pool.Acquire(compressionLevel: 3, declinable: false);
            Assert.True(required.IsOutOfBudget);
            Assert.Equal(1, pool.OutOfBudgetCount);
        }

        [Fact]
        public void SharedOneOffBudgetPermitsConcurrentSpillsWhenPooledBudgetFull()
        {
            // Budget holds 4 pooled slots, one-off budget = budget / 4 = 1 context.
            long budget = 4 * CodecWorkspacePool.EstimatedContextBytes;
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: budget,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 1);

            using var l0 = pool.Acquire(3, declinable: true);
            using var l1 = pool.Acquire(3, declinable: true);
            using var l2 = pool.Acquire(3, declinable: true);
            using var l3 = pool.Acquire(3, declinable: true);
            Assert.False(l0.IsOneOff);
            Assert.False(l1.IsOneOff);
            Assert.False(l2.IsOneOff);
            Assert.False(l3.IsOneOff);

            // 5th acquisition uses the shared one-off budget.
            using var oneOff = pool.Acquire(3, declinable: true);
            Assert.True(oneOff.IsOneOff);
            Assert.False(oneOff.IsOutOfBudget);

            // 6th declinable acquisition is declined because both pooled and one-off budgets are full.
            Assert.Throws<SpillAdmissionDeclinedException>(() => pool.Acquire(3, declinable: true));
        }

        [Fact]
        public void MaxRecordBytesIsEnforcedOnEncodeAndDecode()
        {
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: 4 * 1024 * 1024,
                maxRecordBytes: 1024,
                maxOneOffWorkspaces: 2);
            using var serializer = new CompressedStateSerializer<RawBytesPage>(
                new RawBytesPageSerializer(), 3, GlobalMemoryManager.Instance, pool, maxRecordBytes: 1024);

            // Encode over limit -> SpillCapacityException.
            var tooBig = new RawBytesPage(new byte[2048]);
            var writer = new ArrayBufferWriter<byte>();
            Assert.Throws<SpillCapacityException>(() => serializer.Serialize(writer, tooBig));

            // Encode within limit -> succeeds and round-trips.
            var payload = new byte[512];
            for (int i = 0; i < payload.Length; i++) payload[i] = (byte)(i & 0xFF);
            writer.ResetWrittenCount();
            serializer.Serialize(writer, new RawBytesPage(payload));
            var decoded = serializer.Deserialize(new ReadOnlySequence<byte>(writer.WrittenMemory), writer.WrittenCount);
            Assert.Equal(payload, decoded.Data);

            // Decode with forged header declaring originalLength > maxRecordBytes -> fails BEFORE renting huge buffer.
            var forged = new byte[16];
            BinaryPrimitives.WriteInt32LittleEndian(forged.AsSpan(0, 4), 8);
            BinaryPrimitives.WriteInt32LittleEndian(forged.AsSpan(4, 4), 2048);
            Assert.Throws<SpillCapacityException>(() => serializer.Deserialize(new ReadOnlySequence<byte>(forged), forged.Length));

            // Decode with writtenLength + 8 > maxRecordBytes (header bytes included symmetrically with encode).
            var forgedWritten = new byte[1032];
            BinaryPrimitives.WriteInt32LittleEndian(forgedWritten.AsSpan(0, 4), 1020); // 1020 + 8 = 1028 > 1024
            BinaryPrimitives.WriteInt32LittleEndian(forgedWritten.AsSpan(4, 4), 512);
            Assert.Throws<SpillCapacityException>(() => serializer.Deserialize(new ReadOnlySequence<byte>(forgedWritten), forgedWritten.Length));

            // Truncated frame declaring huge payload fails with InvalidDataException before ArrayPool rent.
            var truncated = new byte[12];
            BinaryPrimitives.WriteInt32LittleEndian(truncated.AsSpan(0, 4), 500);
            BinaryPrimitives.WriteInt32LittleEndian(truncated.AsSpan(4, 4), 500);
            Assert.Throws<InvalidDataException>(() => serializer.Deserialize(new ReadOnlySequence<byte>(truncated), truncated.Length));

            // Post-compression limit check: incompressible data whose originalLength <= maxRecordBytes but compressed + 8 > maxRecordBytes.
            var incompressible = new byte[1020];
            new Random(42).NextBytes(incompressible);
            writer.ResetWrittenCount();
            Assert.Throws<SpillCapacityException>(() => serializer.Serialize(writer, new RawBytesPage(incompressible)));
        }

        [Fact]
        public void MultipleCompressionLevelsSharePoolAndApplyLevelParameter()
        {
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: CodecWorkspacePool.EstimatedContextBytes, // Single shared slot proves level switching on same CCtx.
                maxRecordBytes: 1024 * 1024,
                maxOneOffWorkspaces: 0);
            using var sLevel1 = new CompressedStateSerializer<RawBytesPage>(
                new RawBytesPageSerializer(), 1, GlobalMemoryManager.Instance, pool);
            using var sLevel19 = new CompressedStateSerializer<RawBytesPage>(
                new RawBytesPageSerializer(), 19, GlobalMemoryManager.Instance, pool);

            // Structured text-like data compresses tighter at level 19 than level 1.
            var payload = new byte[32768];
            var rng = new Random(1234);
            for (int i = 0; i < payload.Length; i++)
            {
                payload[i] = (i % 97 < 16) ? (byte)rng.Next(0, 256) : (byte)((i / 3) % 13);
            }

            var w1 = new ArrayBufferWriter<byte>();
            sLevel1.Serialize(w1, new RawBytesPage(payload));
            var d1 = sLevel1.Deserialize(new ReadOnlySequence<byte>(w1.WrittenMemory), w1.WrittenCount);
            Assert.Equal(payload, d1.Data);

            var w19 = new ArrayBufferWriter<byte>();
            sLevel19.Serialize(w19, new RawBytesPage(payload));
            var d19 = sLevel19.Deserialize(new ReadOnlySequence<byte>(w19.WrittenMemory), w19.WrittenCount);
            Assert.Equal(payload, d19.Data);
            Assert.True(w19.WrittenCount < w1.WrittenCount, $"Expected level 19 ({w19.WrittenCount}) < level 1 ({w1.WrittenCount}).");
        }

        [Fact]
        public async Task EvictPageDeclinesWhenSharedCodecPoolIsTransientlyExhausted()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_evict_decline_{Guid.NewGuid():N}");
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
                        CodecPoolBytes = CodecWorkspacePool.EstimatedContextBytes,
                        MaxOneOffWorkspaces = 0
                    }
                };

                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter("evict_decline"), "evict_decline", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var serializer = new CompressedStateSerializer<RawBytesPage>(
                    new RawBytesPageSerializer(), 3, GlobalMemoryManager.Instance, manager.CodecWorkspacePool, options.SpillStoreOptions.MaxRecordBytes);
                var client = await manager.CreateClientAsync<RawBytesPage, EmptyMetadata>(
                    "c1", new StateClientOptions<RawBytesPage> { ValueSerializer = serializer }, GlobalMemoryManager.Instance);

                var key = client.GetNewPageId();
                client.AddOrUpdate(key, new RawBytesPage(new byte[512]));

                // Hold every codec workspace in the pool busy sequentially (so setup does not self-contend on TryEnter) before ForceCleanup.
                int slotCapacity = (int)(manager.CodecWorkspacePool.BudgetBytes / CodecWorkspacePool.EstimatedContextBytes);
                using var releaseLease = new ManualResetEventSlim(false);
                var holders = new List<Task>(slotCapacity);
                try
                {
                    for (int i = 0; i < slotCapacity; i++)
                    {
                        var acquired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        holders.Add(Task.Run(() =>
                        {
                            using var lease = manager.CodecWorkspacePool.Acquire(3, declinable: true);
                            acquired.SetResult();
                            releaseLease.Wait();
                        }));
                        await acquired.Task.WaitAsync(TimeSpan.FromSeconds(15));
                    }

                    await manager.CacheTable.ForceCleanup();

                    Assert.Null(manager.StorageFailure);
                    Assert.False(manager.IsEvictionAdmissionClosed);
                    Assert.Equal(0, manager.CodecWorkspacePool.OutOfBudgetCount);
                    Assert.True(client.TryGetCachedValue(key, out var cached));
                    cached!.Return();
                }
                finally
                {
                    releaseLease.Set();
                    await Task.WhenAll(holders);
                }

                // Once the lease returns, the next cleanup spills cleanly.
                await manager.CacheTable.ForceCleanup();
                Assert.False(client.TryGetCachedValue(key, out _));
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        private sealed class EmptyMetadata : IStorageMetadata
        {
            public bool Updated { get; set; }
        }

        [Fact]
        public async Task SmallPositiveMaxProcessMemoryStillAllowsAtLeastOneCodecWorkspace()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_small_mem_{Guid.NewGuid():N}");
            try
            {
                var options = new StateManagerOptions
                {
                    PersistentStorage = storage,
                    CachePageCount = 0,
                    MinCachePageCount = 0,
                    MaxProcessMemory = 16L * 1024 * 1024,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir },
                    SerializeOptions = new StateSerializeOptions
                    {
                        CompressionType = CompressionType.Zstd,
                        CompressionMethod = CompressionMethod.Page,
                        CompressionLevel = 3
                    }
                };

                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter("small_mem"), "small_mem", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var serializer = new CompressedStateSerializer<RawBytesPage>(
                    new RawBytesPageSerializer(), 3, GlobalMemoryManager.Instance, manager.CodecWorkspacePool, options.SpillStoreOptions.MaxRecordBytes);
                var client = await manager.CreateClientAsync<RawBytesPage, EmptyMetadata>(
                    "c1", new StateClientOptions<RawBytesPage> { ValueSerializer = serializer }, GlobalMemoryManager.Instance);

                for (int i = 0; i < 150; i++)
                {
                    var key = client.GetNewPageId();
                    client.AddOrUpdate(key, new RawBytesPage(new byte[1024]));
                }

                await manager.CacheTable.ForceCleanup();

                Assert.Null(manager.StorageFailure);
                Assert.False(manager.IsEvictionAdmissionClosed);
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
        [InlineData(512L * 1024)]
        [InlineData(0L)]
        [InlineData(-1L)]
        public async Task CodecBudgetBelowOneContextStillSpillsInsteadOfFailingStorage(long codecPoolBytes)
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_tinycodec_{Guid.NewGuid():N}");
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
                        CompressionMethod = CompressionMethod.Page,
                        CompressionLevel = 3
                    },
                    SpillStoreOptions = new SpillStoreOptions { CodecPoolBytes = codecPoolBytes }
                };

                using var manager = new StateManagerSync<StateManagerMetadata>(
                    options, NullLoggerFactory.Instance, new Meter("tinycodec_test"), "tinycodec", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var mgrClient = manager.GetOrCreateClient("op");
                var tree = await mgrClient.GetOrCreateTree("t", new BPlusTreeOptions<long, int, ListKeyContainer<long>, ListValueContainer<int>>
                {
                    Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                    KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                    ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
                await tree.Upsert(1, 10);

                await manager.CacheTable.ForceCleanup();
                Assert.Null(manager.StorageFailure);
                Assert.False(manager.IsEvictionAdmissionClosed);
                // Effective floor must retain at least one real Zstd workspace rather than thrashing contexts per encode.
                Assert.True(manager.CodecWorkspacePool.ActiveSlotCountForTests >= 1);

                var (found, val) = await tree.GetValue(1);
                Assert.True(found);
                Assert.Equal(10, val);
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
        public async Task ContendedAdmissionDoesNotWaitForPoolMonitor(bool declinable)
        {
            using var pool = new CodecWorkspacePool(GlobalMemoryManager.Instance,
                CodecWorkspacePool.EstimatedContextBytes, SpillStoreOptions.DefaultMaxRecordBytes, 0);
            var monitor = typeof(CodecWorkspacePool).GetField("_lock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(pool)!;
            using var releaseMonitor = new ManualResetEventSlim();
            var monitorHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var holder = Task.Run(() =>
            {
                lock (monitor)
                {
                    monitorHeld.SetResult();
                    releaseMonitor.Wait();
                }
            });
            await monitorHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var acquisition = Task.Run(() =>
            {
                try
                {
                    using var lease = pool.Acquire(3, declinable);
                    return (Exception?)null;
                }
                catch (Exception error)
                {
                    return error;
                }
            });
            Exception? result = null;
            Exception? completionError;
            try
            {
                completionError = await Record.ExceptionAsync(async () =>
                    result = await acquisition.WaitAsync(TimeSpan.FromSeconds(15)));
            }
            finally
            {
                releaseMonitor.Set();
                await holder;
                await acquisition;
            }
            Assert.Null(completionError);
            if (declinable)
            {
                Assert.IsType<SpillAdmissionDeclinedException>(result);
            }
            else
            {
                Assert.Null(result);
            }
        }

        [Fact]
        public void ReturningScratchLargerThanBudgetReclaimsIdleWorkspace()
        {
            long budget = CodecWorkspacePool.EstimatedContextBytes;
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: budget,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);

            using (var lease = pool.Acquire(compressionLevel: 3, declinable: true))
            {
                lease.BufferWriter.GetSpan(1024 * 1024);
                lease.BufferWriter.Advance(1024 * 1024);
            }

            Assert.InRange(pool.CurrentBytes, 0, budget);
            Assert.Equal(0, pool.OutOfBudgetCount);
        }

        [Fact]
        public void ReturnReclaimsWorkspaceWhenNativeContextExceedsBudget()
        {
            long budget = CodecWorkspacePool.EstimatedContextBytes;
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: budget,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);

            using (var lease = pool.Acquire(compressionLevel: 19, declinable: true))
            {
                // Level-19 Zstd CCtx on a 256 KiB payload allocates far above EstimatedContextBytes, forcing Return to reclaim the whole slot.
                var src = new byte[256 * 1024];
                var dest = new byte[ZstdSharp.Compressor.GetCompressBound(src.Length)];
                lease.Compressor.Wrap(src, dest);
                Assert.True(lease.Compressor.NativeBytes > budget);
            }

            Assert.Equal(0, pool.ActiveSlotCountForTests);
            Assert.Equal(0, pool.CurrentBytes);
        }

        [Fact]
        public void ReturnDropsScratchAbovePerWorkspaceCap()
        {
            const long budget = 64L * 1024 * 1024;
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: budget,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);

            long oversizedScratch = Math.Max(4L * 1024 * 1024, budget / pool.SlotCountForTests) + (2 * 1024 * 1024);
            using (var lease = pool.Acquire(compressionLevel: 3, declinable: true))
            {
                lease.BufferWriter.GetSpan((int)oversizedScratch);
                lease.BufferWriter.Advance((int)oversizedScratch);
            }

            Assert.Equal(1, pool.ActiveSlotCountForTests);
            Assert.True(pool.CurrentBytes < oversizedScratch,
                $"Expected per-workspace cap to drop oversized scratch, got {pool.CurrentBytes} bytes.");
        }

        [Fact]
        public void RepeatedLargePagesReuseSerializationScratchAfterWarmup()
        {
            const int pageSize = 2 * 1024 * 1024;
            using var pool = new CodecWorkspacePool(
                GlobalMemoryManager.Instance,
                budgetBytes: SpillStoreOptions.DefaultCodecPoolBytes,
                maxRecordBytes: SpillStoreOptions.DefaultMaxRecordBytes,
                maxOneOffWorkspaces: 0);
            using var serializer = new CompressedStateSerializer<RawBytesPage>(
                new RawBytesPageSerializer(), 3, GlobalMemoryManager.Instance, pool);
            var page = new RawBytesPage(new byte[pageSize]);
            var writer = new ArrayBufferWriter<byte>(ZstdSharp.Compressor.GetCompressBound(pageSize + 8));

            serializer.Serialize(writer, page);
            writer.ResetWrittenCount();
            // Scratch buffer must remain retained in the pool within budget after warmup.
            Assert.True(pool.CurrentBytes >= pageSize, $"Expected retained scratch >= {pageSize}, got {pool.CurrentBytes}.");
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 8; i++)
            {
                serializer.Serialize(writer, page);
                writer.ResetWrittenCount();
            }
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            // Without scratch reuse 8 x 2 MiB encodes allocate >16 MiB; ZstdSharp on net8.0 allocates ~21 KiB/call (~173 KiB total) and 0 on net10.0.
            Assert.InRange(allocated, 0, pageSize / 4);
        }
    }
}
