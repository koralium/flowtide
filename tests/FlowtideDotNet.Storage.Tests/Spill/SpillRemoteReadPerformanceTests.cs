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

using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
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
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillRemoteReadPerformanceTests
    {
        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(20);

        private sealed class TempDirectory : IDisposable
        {
            public string Path { get; }

            public TempDirectory(string prefix)
            {
                Path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"ft_{prefix}_{Guid.NewGuid():N}");
                Directory.CreateDirectory(Path);
            }

            public void Dispose()
            {
                if (Directory.Exists(Path))
                {
                    try { Directory.Delete(Path, recursive: true); } catch { }
                }
            }
        }

        private sealed class RecordingRangeProvider : MemoryFileProvider
        {
            private readonly ConcurrentQueue<(ulong FileId, long Offset, int Length)> _reads = new();
            public Func<ulong, long, int, CancellationToken, ValueTask>? OnRangeReadAsync { get; set; }
            public int RangeReadCount => _reads.Count;
            public void ClearRangeReads() { while (_reads.TryDequeue(out _)) { } }

            public override async ValueTask ReadDataFileRangeAsync(
                ulong fileId,
                long offset,
                Memory<byte> destination,
                CancellationToken cancellationToken = default)
            {
                if (OnRangeReadAsync != null)
                {
                    await OnRangeReadAsync(fileId, offset, destination.Length, cancellationToken).ConfigureAwait(false);
                }
                _reads.Enqueue((fileId, offset, destination.Length));
                await base.ReadDataFileRangeAsync(fileId, offset, destination, cancellationToken).ConfigureAwait(false);
            }
        }

        private sealed class NonRangeProviderWrapper : IReservoirStorageProvider
        {
            private readonly MemoryFileProvider _inner;
            private int _readDataFileCount;

            public NonRangeProviderWrapper(MemoryFileProvider inner) => _inner = inner;
            public int ReadDataFileCount => Volatile.Read(ref _readDataFileCount);
            public void ResetReadCount() => Interlocked.Exchange(ref _readDataFileCount, 0);

            public bool SupportsFileListing => _inner.SupportsFileListing;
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
            public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken ct = default) => _inner.WriteDataFileAsync(fileId, crc64, size, isBundled, data, ct);
            public Task DeleteDataFileAsync(ulong fileId, CancellationToken ct = default) => _inner.DeleteDataFileAsync(fileId, ct);
            public Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken ct = default)
            {
                Interlocked.Increment(ref _readDataFileCount);
                return _inner.ReadDataFileAsync(fileId, fileSize, ct);
            }
            public ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken ct = default) where T : ICacheObject => _inner.ReadAsync(fileId, offset, length, crc32, stateSerializer, ct);
            public ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken ct = default) => _inner.GetMemoryAsync(fileId, offset, length, crc32, ct);
            public void Dispose() => _inner.Dispose();
        }

        private sealed class CountedCachePage : ICacheObject
        {
            private readonly object _writeLock = new();
            private int _rentCount = 1;
            private int _disposed;

            public int Value { get; private set; }
            public byte[] Payload { get; }
            public int RentCount => Volatile.Read(ref _rentCount);
            public bool RemovedFromCache { get; set; }

            public CountedCachePage(int value, int payloadLength = 1024)
            {
                Value = value;
                Payload = new byte[payloadLength];
                SetValue(value);
            }

            public void SetValue(int value)
            {
                Value = value;
                BinaryPrimitives.WriteInt32LittleEndian(Payload.AsSpan(0, 4), value);
                Payload.AsSpan(4).Fill((byte)((value * 31 + 7) & 0xFF));
            }

            public CountedCachePage(byte[] raw)
            {
                Payload = raw;
                Value = BinaryPrimitives.ReadInt32LittleEndian(raw.AsSpan(0, 4));
            }

            public void Rent(int count) => Interlocked.Add(ref _rentCount, count);

            public bool TryRent()
            {
                while (true)
                {
                    int cur = Volatile.Read(ref _rentCount);
                    if (cur <= 0)
                    {
                        return false;
                    }
                    if (Interlocked.CompareExchange(ref _rentCount, cur + 1, cur) == cur)
                    {
                        return true;
                    }
                }
            }

            public bool TryReclaimForEviction()
            {
                return Interlocked.CompareExchange(ref _rentCount, 0, 1) == 1;
            }

            public void Return()
            {
                int remaining = Interlocked.Decrement(ref _rentCount);
                if (remaining < 0)
                {
                    throw new InvalidOperationException("CountedCachePage rent count underflowed.");
                }
                if (remaining == 0)
                {
                    Dispose();
                }
            }

            public void EnterWriteLock() => Monitor.Enter(_writeLock);
            public void ExitWriteLock() => Monitor.Exit(_writeLock);
            public void Dispose() => Interlocked.Exchange(ref _disposed, 1);
        }

        private sealed class CountedCachePageSerializer : IStateSerializer<CountedCachePage>
        {
            public int DeserializeCount;
            public ConcurrentBag<CountedCachePage> CreatedPages { get; } = new();
            public Func<CountedCachePage, CountedCachePage>? OnDeserialize { get; set; }

            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;

            public CountedCachePage Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                Interlocked.Increment(ref DeserializeCount);
                var raw = new byte[length];
                bytes.Slice(0, length).CopyTo(raw);
                var page = new CountedCachePage(raw);
                if (OnDeserialize != null)
                {
                    page = OnDeserialize(page);
                }
                CreatedPages.Add(page);
                return page;
            }

            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);

            public void Serialize(in IBufferWriter<byte> bufferWriter, in CountedCachePage value)
            {
                var span = bufferWriter.GetSpan(value.Payload.Length);
                value.Payload.AsSpan().CopyTo(span);
                bufferWriter.Advance(value.Payload.Length);
            }

            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(bufferWriter, (CountedCachePage)value);
        }

        private sealed class EmptyStorageMetadata : IStorageMetadata
        {
            public bool Updated { get; set; }
        }

        private static List<SpillOffloadVictim> SelectSoftVictims(
            SpillTileAllocator allocator,
            SpillPlacementClass placementClass,
            int maxTiles,
            bool emergency = false)
        {
            var output = new List<SpillOffloadVictim>();
            int passCount = emergency ? 1 : 3;
            bool anyMarked = false;
            for (int pass = 0; pass < passCount; pass++)
            {
                if (pass > 0 && !anyMarked)
                {
                    break;
                }
                anyMarked = false;
                long cursor = 0;
                long observed = allocator.TotalTiles;
                long remaining = observed;
                while (remaining > 0)
                {
                    int selected = allocator.TrySelectOffloadVictimsSlice(
                        placementClass,
                        emergency,
                        secondChancePass: pass,
                        maxTiles,
                        maxLiveBytesBudget: -1,
                        maxSingleVictimLiveBytes: -1,
                        maxExtentsToScan: 16,
                        ref cursor,
                        ref remaining,
                        ref observed,
                        output,
                        out _,
                        out bool marked);
                    if (marked)
                    {
                        anyMarked = true;
                    }
                    if (selected > 0)
                    {
                        return output;
                    }
                }
            }
            return output;
        }

        private static async Task<(StateManagerSync<StateManagerMetadata> Manager, BackgroundCommitTests.RecordingStorage Storage, RecordingRangeProvider RemoteProvider, SyncStateClient<CountedCachePage, EmptyStorageMetadata> Client, BackgroundCommitTests.RecordingSession Session, List<long> Keys)>
            CreateBackgroundCommitRemoteFixtureAsync(
                string tempDir,
                string streamName,
                int pageCount,
                int cachePageCount,
                long? remoteReadCacheBytes,
                int remoteBlobTargetBytes = 16 * 1024,
                StreamMemoryManager? memory = null,
                CountedCachePageSerializer? serializer = null,
                long scratchBytes = SpillStoreOptions.DefaultScratchBytes)
        {
            var memAlloc = memory != null ? memory.CreateOperatorMemoryManager("state") : GlobalMemoryManager.Instance;
            var remoteProvider = new RecordingRangeProvider();
            var innerPersist = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var storage = new BackgroundCommitTests.RecordingStorage(innerPersist);
            var options = new StateManagerOptions
            {
                PersistentStorage = storage,
                CachePageCount = cachePageCount,
                MinCachePageCount = cachePageCount,
                BackgroundCommit = true,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(tempDir, "temp") },
                SpillStoreOptions = new SpillStoreOptions
                {
                    LocalDirectory = Path.Combine(tempDir, "spill"),
                    RemoteStorageProvider = remoteProvider,
                    RemoteReadCacheBytes = remoteReadCacheBytes,
                    ScratchBytes = scratchBytes,
                    RemoteBlobTargetBytesForTests = remoteBlobTargetBytes,
                    DisableProactiveRemoteOffloadForTests = true
                }
            };
            var manager = new StateManagerSync<StateManagerMetadata>(
                options,
                NullLoggerFactory.Instance,
                new Meter($"remote_spill_perf_{streamName}"),
                streamName,
                (IStreamMemoryManager?)memory ?? GlobalMemoryManager.Instance);
            await manager.InitializeAsync().ConfigureAwait(false);
            await manager.CacheTable.StopCleanupTask().ConfigureAwait(false);

            var client = (SyncStateClient<CountedCachePage, EmptyStorageMetadata>)await manager.CreateClientAsync<CountedCachePage, EmptyStorageMetadata>(
                "pages",
                new StateClientOptions<CountedCachePage> { ValueSerializer = serializer ?? new CountedCachePageSerializer() },
                memAlloc).ConfigureAwait(false);
            var session = storage.Sessions.Last();
            var keys = new List<long>(pageCount);
            for (int i = 0; i < pageCount; i++)
            {
                long k = client.GetNewPageId();
                client.AddOrUpdate(k, new CountedCachePage(i + 100));
                keys.Add(k);
            }
            return (manager, storage, remoteProvider, client, session, keys);
        }

        [Fact]
        public void SoftOffload_ProtectsRecentlyReadTileAndOffloadsColdSiblingsFirst()
        {
            using var memory = new StreamMemoryManager("clock_hot_vs_cold");
            var alloc = memory.CreateOperatorMemoryManager("alloc");
            var budget = new SpillMetadataBudget(-1);
            using (var tiles = new SpillTileAllocator(alloc, budget, maxDiskBytes: -1, emergencyReserveTiles: 2))
            {
                Span<uint> idx = stackalloc uint[3];
                Span<uint> gen = stackalloc uint[3];
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(3));
                Assert.True(tiles.TryAllocateTiles(3, fromReservation: true, idx, gen));
                uint t0 = idx[0], t1 = idx[1], t2 = idx[2];
                uint g0 = tiles.PublishTile(t0, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[0]);
                uint g1 = tiles.PublishTile(t1, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[1]);
                uint g2 = tiles.PublishTile(t2, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[2]);

                // Simulate a recent read on tile 0 (sets 2-bit CLOCK = 3); tiles 1 and 2 remain cold (CLOCK = 0).
                Assert.True(tiles.TryPinTile(t0, g0));
                tiles.UnpinTile(t0, g0);

                // Pass 0 decrements t0 (3->2) and marks t1/t2 second-chance; Pass 1 must still skip hot t0 and pick cold t1.
                var victims = SelectSoftVictims(tiles, SpillPlacementClass.EphemeralTree, maxTiles: 1);
                Assert.Single(victims);
                Assert.Equal(t1, victims[0].TileIndex);
                tiles.EndCollect(victims[0].TileIndex, victims[0].Generation);

                // Next sweep picks cold t2 before hot t0.
                var victims2 = SelectSoftVictims(tiles, SpillPlacementClass.EphemeralTree, maxTiles: 2);
                Assert.NotEmpty(victims2);
                Assert.All(victims2, v => Assert.NotEqual(t0, v.TileIndex));
                foreach (var v in victims2)
                {
                    tiles.EndCollect(v.TileIndex, v.Generation);
                }

                // Retire cold tiles so only t0 remains; after cooling sweeps t0 eventually becomes selectable.
                tiles.ReleaseLiveBytes(t1, 4096);
                tiles.ReleaseLiveBytes(t2, 4096);
                var cooled = SelectSoftVictims(tiles, SpillPlacementClass.EphemeralTree, maxTiles: 1);
                Assert.Single(cooled);
                Assert.Equal(t0, cooled[0].TileIndex);
                tiles.EndCollect(cooled[0].TileIndex, cooled[0].Generation);
                tiles.ReleaseLiveBytes(t0, 4096);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void SoftOffload_WhenAllTilesAreHot_Pass2StillMakesForwardProgress()
        {
            using var memory = new StreamMemoryManager("clock_all_hot");
            var alloc = memory.CreateOperatorMemoryManager("alloc");
            var budget = new SpillMetadataBudget(-1);
            using (var tiles = new SpillTileAllocator(alloc, budget, maxDiskBytes: -1, emergencyReserveTiles: 2))
            {
                Span<uint> idx = stackalloc uint[2];
                Span<uint> gen = stackalloc uint[2];
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(2));
                Assert.True(tiles.TryAllocateTiles(2, fromReservation: true, idx, gen));
                uint t0 = idx[0], t1 = idx[1];
                uint g0 = tiles.PublishTile(t0, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[0]);
                uint g1 = tiles.PublishTile(t1, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[1]);

                Assert.True(tiles.TryPinTile(t0, g0));
                tiles.UnpinTile(t0, g0);
                Assert.True(tiles.TryPinTile(t1, g1));
                tiles.UnpinTile(t1, g1);

                var victims = SelectSoftVictims(tiles, SpillPlacementClass.EphemeralTree, maxTiles: 1);
                Assert.Single(victims);
                tiles.EndCollect(victims[0].TileIndex, victims[0].Generation);
                tiles.ReleaseLiveBytes(t0, 4096);
                tiles.ReleaseLiveBytes(t1, 4096);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void SoftOffload_ReadOnceTile_CoolsOneStepPerFirstPassUntilSecondPassSelectsIt()
        {
            using var memory = new StreamMemoryManager("clock_decrement");
            var alloc = memory.CreateOperatorMemoryManager("alloc");
            var budget = new SpillMetadataBudget(-1);
            using (var tiles = new SpillTileAllocator(alloc, budget, maxDiskBytes: -1, emergencyReserveTiles: 2))
            {
                Span<uint> idx = stackalloc uint[1];
                Span<uint> gen = stackalloc uint[1];
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(1));
                Assert.True(tiles.TryAllocateTiles(1, fromReservation: true, idx, gen));
                uint t0 = idx[0];
                uint g0 = tiles.PublishTile(t0, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[0]);
                Assert.True(tiles.TryPinTile(t0, g0));
                tiles.UnpinTile(t0, g0);

                // Each first-pass sweep cools the read tile one step; the second pass skips it until it reaches zero.
                for (int sweep = 0; sweep < 3; sweep++)
                {
                    Assert.Empty(SelectSoftVictimsSinglePass(tiles, SpillPlacementClass.EphemeralTree, secondChancePass: 1));
                    Assert.Empty(SelectSoftVictimsSinglePass(tiles, SpillPlacementClass.EphemeralTree, secondChancePass: 0));
                }
                var victims = SelectSoftVictimsSinglePass(tiles, SpillPlacementClass.EphemeralTree, secondChancePass: 1);
                Assert.Single(victims);
                Assert.Equal(t0, victims[0].TileIndex);
                tiles.EndCollect(victims[0].TileIndex, victims[0].Generation);
                tiles.ReleaseLiveBytes(t0, 4096);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        private static List<SpillOffloadVictim> SelectSoftVictimsSinglePass(
            SpillTileAllocator allocator,
            SpillPlacementClass placementClass,
            int secondChancePass)
        {
            var output = new List<SpillOffloadVictim>();
            long cursor = 0;
            long observed = allocator.TotalTiles;
            long remaining = observed;
            while (remaining > 0)
            {
                int selected = allocator.TrySelectOffloadVictimsSlice(
                    placementClass,
                    emergency: false,
                    secondChancePass: secondChancePass,
                    maxTiles: 1,
                    maxLiveBytesBudget: -1,
                    maxSingleVictimLiveBytes: -1,
                    maxExtentsToScan: 16,
                    ref cursor,
                    ref remaining,
                    ref observed,
                    output,
                    out _,
                    out _);
                if (selected > 0)
                {
                    break;
                }
            }
            return output;
        }

        [Fact]
        public void EmergencyOffload_BypassesReadRecencyClock()
        {
            using var memory = new StreamMemoryManager("clock_emergency");
            var alloc = memory.CreateOperatorMemoryManager("alloc");
            var budget = new SpillMetadataBudget(-1);
            using (var tiles = new SpillTileAllocator(alloc, budget, maxDiskBytes: -1, emergencyReserveTiles: 2))
            {
                Span<uint> idx = stackalloc uint[1];
                Span<uint> gen = stackalloc uint[1];
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(1));
                Assert.True(tiles.TryAllocateTiles(1, fromReservation: true, idx, gen));
                uint t0 = idx[0];
                uint g0 = tiles.PublishTile(t0, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[0]);
                Assert.True(tiles.TryPinTile(t0, g0));
                tiles.UnpinTile(t0, g0);

                var victims = SelectSoftVictims(tiles, SpillPlacementClass.EphemeralTree, maxTiles: 1, emergency: true);
                Assert.Single(victims);
                Assert.Equal(t0, victims[0].TileIndex);
                tiles.EndCollect(victims[0].TileIndex, victims[0].Generation);
                tiles.ReleaseLiveBytes(t0, 4096);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void TileClockBits_PreservedAcrossUnpinAndEndCollect()
        {
            using var memory = new StreamMemoryManager("clock_endcollect");
            var alloc = memory.CreateOperatorMemoryManager("alloc");
            var budget = new SpillMetadataBudget(-1);
            using (var tiles = new SpillTileAllocator(alloc, budget, maxDiskBytes: -1, emergencyReserveTiles: 2))
            {
                Span<uint> idx = stackalloc uint[2];
                Span<uint> gen = stackalloc uint[2];
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(2));
                Assert.True(tiles.TryAllocateTiles(2, fromReservation: true, idx, gen));
                uint t0 = idx[0], t1 = idx[1];
                uint g0 = tiles.PublishTile(t0, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[0]);
                uint g1 = tiles.PublishTile(t1, SpillTileKind.Packed, SpillPlacementClass.EphemeralTree, liveBytes: 4096, expectedGeneration: gen[1]);

                // Pin/unpin t0 to set CLOCK=3, then simulate a canceled collection cycle on t0.
                Assert.True(tiles.TryPinLiveTile(t0, out uint pinnedGen));
                Assert.Equal(g0, pinnedGen);
                tiles.UnpinTile(t0, pinnedGen);
                Assert.True(tiles.TryBeginCollect(t0, out uint colGen));
                Assert.Equal(g0, colGen);
                tiles.EndCollect(t0, colGen);

                // t0's CLOCK bits must survive TryBeginCollect -> EndCollect so cold t1 is still chosen ahead of t0.
                var victims = SelectSoftVictims(tiles, SpillPlacementClass.EphemeralTree, maxTiles: 1);
                Assert.Single(victims);
                Assert.Equal(t1, victims[0].TileIndex);
                tiles.EndCollect(victims[0].TileIndex, victims[0].Generation);
                tiles.ReleaseLiveBytes(t0, 4096);
                tiles.ReleaseLiveBytes(t1, 4096);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task SoftOffload_StorePass_ProtectsHotLocalTilesAcrossPassesAndDecrementsClock()
        {
            using var tempDir = new TempDirectory("store_clock_offload");
            using var memory = new StreamMemoryManager("store_clock_offload");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 256 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "store_clock_offload"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                // Write 3 packed tiles worth of records (one large packed record per tile).
                int recLen = 200 * 1024;
                for (long k = 1; k <= 3; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, recLen)), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TestTimeout);
                await store.InitializeRemoteAsync().WaitAsync(TestTimeout);

                // Read key 1 so tile 0 gets CLOCK=3 while keys 2 and 3 remain cold (CLOCK=0).
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);

                // First real SpillStore soft offload pass must keep hot key 1 local and offload a cold tile first.
                var pass1 = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: false, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
                Assert.Equal(RemoteWorkPassOutcome.Progressed, pass1);
                Assert.True(tree.Table.TryGet(1, out var e1) && e1.LocationKind == SpillLocationKind.LocalTile);

                // Second soft offload pass must offload the other cold tile while hot key 1 still stays local.
                var pass2 = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: false, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
                Assert.Equal(RemoteWorkPassOutcome.Progressed, pass2);
                Assert.True(tree.Table.TryGet(1, out var e1After2) && e1After2.LocationKind == SpillLocationKind.LocalTile);
                Assert.True(tree.Table.TryGet(2, out var e2) && e2.LocationKind == SpillLocationKind.RemoteBlob);
                Assert.True(tree.Table.TryGet(3, out var e3) && e3.LocationKind == SpillLocationKind.RemoteBlob);

                // Re-read key 1 so its clock is refreshed to 3 and only the forced third pass can select it.
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);

                // With only hot key 1 left on local disk, Pass 2 guarantees forward progress and offloads key 1.
                var pass3 = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: false, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
                Assert.Equal(RemoteWorkPassOutcome.Progressed, pass3);
                Assert.True(tree.Table.TryGet(1, out var e1After3) && e1After3.LocationKind == SpillLocationKind.RemoteBlob);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CommitWalk_RemoteKeys_OrderedAndCoalescedIntoFewerRemoteReads()
        {
            using var memory = new StreamMemoryManager("commit_walk_coalesce");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                const int KeyCount = 40;
                var expected = new Dictionary<long, byte[]>();
                for (long k = 1; k <= KeyCount; k++)
                {
                    // Include an empty payload to verify OwnedSpillBytes.IsValid on zero-length records.
                    var data = k == 1 ? Array.Empty<byte>() : SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2048);
                    expected[k] = data;
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(data), serializer));
                }

                Assert.Equal(KeyCount, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                provider.ClearRangeReads();

                // Provide keys in reverse order; commit walk must reorder by (blob, offset) and coalesce reads.
                var scrambledKeys = Enumerable.Range(1, KeyCount).Select(static i => (long)i).Reverse().ToArray();
                using (var walk = tree.BeginCommitWalk(scrambledKeys))
                {
                    var ordered = walk.OrderedKeys;
                    Assert.Equal(KeyCount, ordered.Length);
                    for (int i = 0; i < ordered.Length; i++)
                    {
                        await walk.PrepareAsync(i);
                        long k = ordered.Span[i];
                        using var owned = await walk.ReadOwnedAsync(k, 1);
                        Assert.True(owned.IsValid);
                        Assert.Equal(expected[k], owned.Memory.ToArray());
                    }
                }

                Assert.InRange(provider.RangeReadCount, 1, 6);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CommitWalk_WindowEndIndex_DoesNotRefetchWhenForegroundClaimsMidWindow()
        {
            using var memory = new StreamMemoryManager("commit_walk_window");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                const int KeyCount = 20;
                for (long k = 1; k <= KeyCount; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 1024)), serializer));
                }
                Assert.Equal(KeyCount, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                provider.ClearRangeReads();

                var keys = Enumerable.Range(1, KeyCount).Select(static i => (long)i).ToArray();
                using (var walk = tree.BeginCommitWalk(keys))
                {
                    await walk.PrepareAsync(0);
                    int readsAfterFirstWindow = provider.RangeReadCount;
                    Assert.True(readsAfterFirstWindow >= 1);

                    // Skip key 0 (simulating foreground claim) and advance across the entire window without re-fetching.
                    for (int i = 1; i < KeyCount; i++)
                    {
                        await walk.PrepareAsync(i);
                        long k = walk.OrderedKeys.Span[i];
                        using var owned = await walk.ReadOwnedAsync(k, 1);
                        Assert.True(owned.IsValid);
                    }
                    Assert.Equal(readsAfterFirstWindow, provider.RangeReadCount);
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CommitWalk_ExpectedVersionFilter_SkipsDeletedCachedAndStaleVersionKeys()
        {
            using var memory = new StreamMemoryManager("commit_walk_filter");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 8 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Put keys 1..4 in blob 1 (needed) and keys 5..8 in blob 2 (skipped by filter).
                for (long k = 1; k <= 8; k++)
                {
                    tree.Write(k, version: 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2000)), serializer));
                }
                Assert.Equal(8, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree, targetBytesOverride: 8 * 1024));
                provider.ClearRangeReads();

                var keys = Enumerable.Range(1, 8).Select(static i => (long)i).ToArray();
                // Keys 1..4 owed at version 1; keys 5..6 skipped (-1); keys 7..8 owed at version 2 (stale mismatch).
                using (var walk = tree.BeginCommitWalk(keys, k => k <= 4 ? 1L : (k <= 6 ? -1L : 2L)))
                {
                    await walk.PrepareAsync(0);
                    int readsAfterPrepare = provider.RangeReadCount;
                    Assert.Equal(1, readsAfterPrepare);

                    for (int i = 0; i < walk.OrderedKeys.Length; i++)
                    {
                        long k = walk.OrderedKeys.Span[i];
                        if (k <= 4)
                        {
                            using var owned = await walk.ReadOwnedAsync(k, 1);
                            Assert.True(owned.IsValid);
                            SpillStoreTestHelpers.AssertKeyStampedPayload(k, owned.Memory.ToArray());
                        }
                    }
                    // No additional remote reads were needed for the prefetched matching keys.
                    Assert.Equal(readsAfterPrepare, provider.RangeReadCount);
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadOwnedBatchAsync_TerminalIoFailure_CancelsSiblingsUnpinsAndTriggersTerminalFailure()
        {
            using var memory = new StreamMemoryManager("owned_batch_io_fail");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();
            Exception? terminalRecorded = null;

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 8 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                onTerminalFailure: ex => Interlocked.CompareExchange(ref terminalRecorded, ex, null),
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Place key 1 and key 2 in two separate remote blobs.
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 6000)), serializer));
                tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 6000)), serializer));
                Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree, targetBytesOverride: 8 * 1024));

                var siblingEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var siblingCanceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int callNum = 0;

                provider.OnRangeReadAsync = async (fileId, off, len, ct) =>
                {
                    int n = Interlocked.Increment(ref callNum);
                    if (n == 1)
                    {
                        siblingEntered.TrySetResult();
                        var waitTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        using var reg = ct.Register(() =>
                        {
                            siblingCanceled.TrySetResult();
                            waitTcs.TrySetCanceled(ct);
                        });
                        await waitTcs.Task.ConfigureAwait(false);
                    }
                    else
                    {
                        await siblingEntered.Task.WaitAsync(TestTimeout).ConfigureAwait(false);
                        throw new IOException("Injected remote owned-batch read failure.");
                    }
                };

                var results = new OwnedSpillBytes[2];
                await Assert.ThrowsAsync<IOException>(async () =>
                    await tree.ReadOwnedBatchAsync(new long[] { 1, 2 }, new long[] { 1, 1 }, results).AsTask().WaitAsync(TestTimeout));

                await siblingCanceled.Task.WaitAsync(TestTimeout);
                Assert.All(results, r => Assert.False(r.IsValid));
                Assert.NotNull(terminalRecorded);
                Assert.NotNull(store.TerminalFailure);
                // Freeing both keys must retire immediately with zero pins stranded.
                tree.Free(1);
                tree.Free(2);
                Assert.Equal(0L, store.RemoteTier!.Directory.RetiredPendingUnpinBytes);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadOwnedBatchAsync_TreeResetMidFlight_RejectsAndReleasesBuffers()
        {
            using var memory = new StreamMemoryManager("owned_batch_reset");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 16 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 2048)), serializer));
                tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 2048)), serializer));
                Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                provider.OnRangeReadAsync = async (_, _, _, _) =>
                {
                    entered.TrySetResult();
                    await release.Task.ConfigureAwait(false);
                };

                var results = new OwnedSpillBytes[2];
                var readTask = tree.ReadOwnedBatchAsync(new long[] { 1, 2 }, new long[] { 1, 1 }, results).AsTask();
                try
                {
                    await entered.Task.WaitAsync(TestTimeout);
                    tree.ResetTree();
                    release.TrySetResult();

                    await Assert.ThrowsAsync<InvalidOperationException>(() => readTask.WaitAsync(TestTimeout));
                    Assert.All(results, r => Assert.False(r.IsValid));
                    Assert.Equal(0L, store.RemoteTier!.Directory.RetiredPendingUnpinBytes);
                }
                finally
                {
                    release.TrySetResult();
                    try { await readTask.WaitAsync(TestTimeout); } catch { }
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_ForegroundBulkFetch_CoalescesOwedSpilledKeysAndWritesOnce()
        {
            using var tempDir = new TempDirectory("bgcommit_bulk_owed");
            using var memory = new StreamMemoryManager("bgcommit_bulk_owed");
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "bulk_owed", pageCount: 60, cachePageCount: 16, remoteReadCacheBytes: 0, memory: memory);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                var spilledKeys = keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                Assert.Equal(spilledKeys.Count, moved);
                Assert.True(spilledKeys.Count >= 35, $"Expected at least 35 spilled keys, got {spilledKeys.Count}.");

                using (var gate = new BackgroundCommitTests.WalkGate(manager))
                {
                    await client.Commit().AsTask().WaitAsync(TestTimeout);
                    await gate.Blocked.WaitAsync(TestTimeout);

                    remoteProvider.ClearRangeReads();
                    var fetchList = spilledKeys.Take(30).ToList();
                    fetchList.Add(spilledKeys[0]);
                    fetchList.Add(spilledKeys[5]);
                    var fetchKeys = fetchList.ToArray();
                    var results = new CountedCachePage?[fetchKeys.Length];

                    await client.FetchUncachedBatchAsync(fetchKeys, results).AsTask().WaitAsync(TestTimeout);

                    Assert.InRange(remoteProvider.RangeReadCount, 1, 8);

                    for (int i = 0; i < fetchKeys.Length; i++)
                    {
                        Assert.NotNull(results[i]);
                        int expectedIdx = keys.IndexOf(fetchKeys[i]);
                        Assert.Equal(expectedIdx + 100, results[i]!.Value);
                        results[i]!.Return();
                    }

                    gate.Release();
                }

                await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);

                foreach (long k in keys)
                {
                    Assert.Equal(1, session.TotalWriteCount(k));
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_ForegroundBatchFetch_MixedOwedNonOwedDeletedAndModifiedKeys()
        {
            using var tempDir = new TempDirectory("bgcommit_bulk_mixed");
            using var memory = new StreamMemoryManager("bgcommit_bulk_mixed");
            var serializer = new CountedCachePageSerializer();
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "bulk_mixed", pageCount: 36, cachePageCount: 8, remoteReadCacheBytes: 0, remoteBlobTargetBytes: 64 * 1024, memory: memory, serializer: serializer);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                var spilledKeys = keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                Assert.Equal(spilledKeys.Count, moved);
                Assert.True(spilledKeys.Count >= 18);

                long warmKey = spilledKeys[0];
                long owed1 = spilledKeys[1];
                long owed2 = spilledKeys[2];
                long owed3 = spilledKeys[3];
                long modifiedAfterCommitKey = spilledKeys[4];
                long deletedOwedKey = spilledKeys[10];

                var warm = await client.GetValue(warmKey);
                Assert.NotNull(warm);
                warm!.Return();

                using (var gate = new BackgroundCommitTests.WalkGate(manager))
                {
                    await client.Commit().AsTask().WaitAsync(TestTimeout);
                    await gate.Blocked.WaitAsync(TestTimeout);

                    // Mutate an owed key in generation 2 so its live value differs from its checkpoint snapshot.
                    var existingForMod = await client.GetValue(modifiedAfterCommitKey);
                    existingForMod!.SetValue(7777);
                    client.AddOrUpdate(modifiedAfterCommitKey, existingForMod);
                    existingForMod.Return();

                    // Create new non-owed pages in generation 2, force them out to spill and offload them.
                    var extraGen2Keys = new List<long>();
                    for (int e = 0; e < 20; e++)
                    {
                        long nk = client.GetNewPageId();
                        client.AddOrUpdate(nk, new CountedCachePage(9000 + e));
                        extraGen2Keys.Add(nk);
                    }
                    await manager.CacheTable.ForceCleanup();
                    await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                    var spilledNonOwed = extraGen2Keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                    Assert.True(spilledNonOwed.Count >= 8);

                    var warmAgain = await client.GetValue(warmKey);
                    warmAgain!.Return();
                    client.Delete(deletedOwedKey);

                    // Fetch mixed batch including warm hit, owed remote spills (with dup), modified key, and 8 non-owed remote spills (with dup).
                    remoteProvider.ClearRangeReads();
                    var batch = new List<long> { warmKey, owed1, owed2, owed3, owed1, modifiedAfterCommitKey };
                    batch.AddRange(spilledNonOwed.Take(8));
                    batch.Add(spilledNonOwed[0]);
                    var batchArr = batch.ToArray();
                    var results = new CountedCachePage?[batchArr.Length];
                    await client.FetchUncachedBatchAsync(batchArr, results).AsTask().WaitAsync(TestTimeout);

                    // Both owed and non-owed remote spills must coalesce rather than falling back to 11+ individual GETs.
                    Assert.InRange(remoteProvider.RangeReadCount, 1, 6);

                    Assert.Equal(keys.IndexOf(warmKey) + 100, results[0]!.Value);
                    Assert.Equal(keys.IndexOf(owed1) + 100, results[1]!.Value);
                    Assert.Equal(keys.IndexOf(owed2) + 100, results[2]!.Value);
                    Assert.Equal(keys.IndexOf(owed3) + 100, results[3]!.Value);
                    Assert.Equal(keys.IndexOf(owed1) + 100, results[4]!.Value);
                    Assert.Equal(7777, results[5]!.Value);
                    for (int j = 0; j < 8; j++)
                    {
                        Assert.Equal(9000 + extraGen2Keys.IndexOf(spilledNonOwed[j]), results[6 + j]!.Value);
                    }
                    Assert.Equal(9000 + extraGen2Keys.IndexOf(spilledNonOwed[0]), results[14]!.Value);

                    foreach (var r in results)
                    {
                        r!.Return();
                    }

                    // Requesting the deleted owed key in a batch preserves its gen-1 checkpoint write, keeps it deleted, and matches GetValue.
                    var delResults = new CountedCachePage?[2];
                    await client.FetchUncachedBatchAsync(new long[] { warmKey, deletedOwedKey }, delResults).AsTask().WaitAsync(TestTimeout);
                    Assert.Equal(keys.IndexOf(warmKey) + 100, delResults[0]!.Value);
                    delResults[0]!.Return();
                    Assert.NotNull(delResults[1]);
                    Assert.Equal(keys.IndexOf(deletedOwedKey) + 100, delResults[1]!.Value);
                    delResults[1]!.Return();
                    Assert.True(client.IsDeletedForTests(deletedOwedKey));

                    gate.Release();
                }

                await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);
                foreach (long k in keys)
                {
                    Assert.Equal(1, session.TotalWriteCount(k));
                }
            }
            Assert.All(serializer.CreatedPages, p => Assert.Equal(0, p.RentCount));
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_ForegroundBatchFetch_SessionWriteFailure_RestoresPendingAndReturnsRents()
        {
            using var tempDir = new TempDirectory("bgcommit_bulk_fault");
            using var memory = new StreamMemoryManager("bgcommit_bulk_fault");
            var serializer = new CountedCachePageSerializer();
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "bulk_fault", pageCount: 24, cachePageCount: 8, remoteReadCacheBytes: 0, memory: memory, serializer: serializer);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                var spilledKeys = keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                Assert.Equal(spilledKeys.Count, moved);
                Assert.True(spilledKeys.Count >= 6);

                using (var gate = new BackgroundCommitTests.WalkGate(manager))
                {
                    await client.Commit().AsTask().WaitAsync(TestTimeout);
                    await gate.Blocked.WaitAsync(TestTimeout);

                    // Create a non-owed cached page so slot 0 rents it during classification before owed key 2 faults.
                    long nonOwedCachedKey = client.GetNewPageId();
                    var nonOwedPage = new CountedCachePage(8888);
                    client.AddOrUpdate(nonOwedCachedKey, nonOwedPage);
                    int rentBeforeFetch = nonOwedPage.RentCount;

                    session.FaultingKeys[spilledKeys[2]] = 1;
                    var fetchKeys = new long[] { nonOwedCachedKey, spilledKeys[0], spilledKeys[1], spilledKeys[2], spilledKeys[3] };
                    var results = new CountedCachePage?[fetchKeys.Length];

                    await Assert.ThrowsAsync<IOException>(async () =>
                        await client.FetchUncachedBatchAsync(fetchKeys, results).AsTask().WaitAsync(TestTimeout));

                    // All slots must be cleared, failed key remains owed, and the cached page's rent must be restored.
                    Assert.All(results, r => Assert.Null(r));
                    Assert.Equal(rentBeforeFetch, nonOwedPage.RentCount);
                    Assert.True(client.IsOwedForTests(spilledKeys[2]));
                    Assert.Equal(0, session.TotalWriteCount(spilledKeys[2]));

                    gate.Release();
                }

                await Assert.ThrowsAsync<IOException>(() => ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout));
            }
            Assert.All(serializer.CreatedPages, p => Assert.Equal(0, p.RentCount));
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_RemoteCommitWalk_CoalescesRemoteReadsOutsideLock()
        {
            using var tempDir = new TempDirectory("bgcommit_walk_coalesce");
            using var memory = new StreamMemoryManager("bgcommit_walk_coalesce");
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "walk_coalesce", pageCount: 60, cachePageCount: 8, remoteReadCacheBytes: 0, memory: memory);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                Assert.True(moved >= 40, $"Expected at least 40 remote spilled pages, got {moved}.");

                remoteProvider.ClearRangeReads();
                var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var readRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int gatedOnce = 0;
                remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                {
                    if (Interlocked.Exchange(ref gatedOnce, 1) == 0)
                    {
                        readEntered.TrySetResult();
                        await readRelease.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                await client.Commit().AsTask().WaitAsync(TestTimeout);
                await readEntered.Task.WaitAsync(TestTimeout);

                // While remote commit-walk prefetch is blocked in I/O, the commit-evict lock must be free.
                bool acquired = client.CommitEvictLockForTests.Wait(0);
                if (acquired)
                {
                    client.CommitEvictLockForTests.Release();
                }
                readRelease.TrySetResult();
                await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);

                Assert.True(acquired);
                Assert.InRange(remoteProvider.RangeReadCount, 1, 10);
                foreach (long k in keys)
                {
                    Assert.Equal(1, session.TotalWriteCount(k));
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_SecondReadToDifferentPageInSameBlob_ServesFromLocalCacheWithZeroRemoteCalls()
        {
            using var tempDir = new TempDirectory("rcache_same_blob");
            using var memory = new StreamMemoryManager("rcache_same_blob");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_same_blob"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                const int Keys = 10;
                for (long k = 1; k <= Keys; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2048)), serializer));
                }
                Assert.Equal(Keys, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                provider.ClearRangeReads();

                // First read downloads the whole blob once into local SSD cache.
                var first = await tree.ReadAsync(1, serializer);
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, first.Data);
                Assert.Equal(1, provider.RangeReadCount);
                Assert.Equal(1, store.RemoteTier!.ReadCacheMissesTotal);
                Assert.True(store.RemoteTier.ReadCacheBytes > 0);

                // Subsequent reads to DIFFERENT keys in the same blob must hit local cache with zero remote calls.
                for (long k = 2; k <= Keys; k++)
                {
                    var p = await tree.ReadAsync(k, serializer);
                    SpillStoreTestHelpers.AssertKeyStampedPayload(k, p.Data);
                }

                Assert.Equal(1, provider.RangeReadCount);
                Assert.Equal(Keys - 1, store.RemoteTier.ReadCacheHitsTotal);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_SingleFlight_ConcurrentMissesIssueOneDownload_AndLeaderCancelDoesNotFailJoiners()
        {
            using var tempDir = new TempDirectory("rcache_singleflight");
            using var memory = new StreamMemoryManager("rcache_singleflight");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_singleflight"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                // Blob 1: keys 1..8 (single-flight dedup test). Blob 2: keys 101..102 (leader cancel isolation test).
                for (long k = 1; k <= 8; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2048)), serializer));
                }
                Assert.Equal(8, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                tree.Write(101, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(101, 1, 2048)), serializer));
                tree.Write(102, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(102, 1, 2048)), serializer));
                Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                // Part A: 8 concurrent reads on uncached blob 1 issue exactly 1 remote download.
                provider.ClearRangeReads();
                var enteredA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int joinedA = 0;
                var allJoinersWaitingA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.RemoteTier!.ReadCacheForTests!.OnBeforeJoinWaitForTests = _ =>
                {
                    if (Interlocked.Increment(ref joinedA) == 7)
                    {
                        allJoinersWaitingA.TrySetResult();
                    }
                };
                provider.OnRangeReadAsync = async (_, _, _, ct) =>
                {
                    enteredA.TrySetResult();
                    await releaseA.Task.WaitAsync(ct).ConfigureAwait(false);
                };

                var tasksA = Enumerable.Range(1, 8)
                    .Select(k => tree.ReadAsync(k, serializer).AsTask())
                    .ToArray();
                await enteredA.Task.WaitAsync(TestTimeout);
                await allJoinersWaitingA.Task.WaitAsync(TestTimeout);
                releaseA.TrySetResult();
                var resultsA = await Task.WhenAll(tasksA).WaitAsync(TestTimeout);
                for (int i = 0; i < resultsA.Length; i++)
                {
                    SpillStoreTestHelpers.AssertKeyStampedPayload(i + 1, resultsA[i].Data);
                }
                Assert.Equal(1, provider.RangeReadCount);

                // Part B: Leader cancels its own CancellationToken; joiner must still succeed cleanly.
                provider.ClearRangeReads();
                var enteredB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var joinerWaitingB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.RemoteTier.ReadCacheForTests!.OnBeforeJoinWaitForTests = _ => joinerWaitingB.TrySetResult();
                int bCalls = 0;
                provider.OnRangeReadAsync = async (_, _, _, ct) =>
                {
                    if (Interlocked.Increment(ref bCalls) == 1)
                    {
                        enteredB.TrySetResult();
                        var waitCancel = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        using var reg = ct.Register(() => waitCancel.TrySetCanceled(ct));
                        await waitCancel.Task.ConfigureAwait(false);
                    }
                };

                using var leaderCts = new CancellationTokenSource();
                var leaderRes = new SpillTestPayload?[1];
                var leaderTask = tree.ReadBatchAsync(new long[] { 101 }, serializer, leaderRes, leaderCts.Token).AsTask();
                await enteredB.Task.WaitAsync(TestTimeout);

                var joinerRes = new SpillTestPayload?[1];
                var joinerTask = tree.ReadBatchAsync(new long[] { 102 }, serializer, joinerRes, CancellationToken.None).AsTask();
                await joinerWaitingB.Task.WaitAsync(TestTimeout);
                leaderCts.Cancel();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => leaderTask.WaitAsync(TestTimeout));
                await joinerTask.WaitAsync(TestTimeout);
                Assert.NotNull(joinerRes[0]);
                SpillStoreTestHelpers.AssertKeyStampedPayload(102, joinerRes[0]!.Data);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_LruEviction_RespectsBudgetAndKeepsHotBlobResident()
        {
            using var tempDir = new TempDirectory("rcache_lru");
            using var memory = new StreamMemoryManager("rcache_lru");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            // Each blob holds ~10 KiB; budget 24 KiB fits 2 blobs but not 3.
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 24 * 1024,
                    RemoteBlobTargetBytesForTests = 12 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_lru"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                for (long k = 1; k <= 3; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 10 * 1024)), serializer));
                    Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                }

                provider.ClearRangeReads();
                // Populate blob 1, then blob 2.
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);
                SpillStoreTestHelpers.AssertKeyStampedPayload(2, (await tree.ReadAsync(2, serializer)).Data);
                Assert.Equal(2, provider.RangeReadCount);

                // Touch blob 1 so blob 2 becomes LRU.
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);
                Assert.Equal(2, provider.RangeReadCount);

                // Read blob 3 -> must evict LRU blob 2 while keeping hot blob 1.
                SpillStoreTestHelpers.AssertKeyStampedPayload(3, (await tree.ReadAsync(3, serializer)).Data);
                Assert.Equal(3, provider.RangeReadCount);
                Assert.True(store.RemoteTier!.ReadCacheBytes <= 24 * 1024);

                // Blob 1 must still be a cache hit (0 extra remote reads); blob 2 must miss (+1 remote read).
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);
                Assert.Equal(3, provider.RangeReadCount);
                SpillStoreTestHelpers.AssertKeyStampedPayload(2, (await tree.ReadAsync(2, serializer)).Data);
                Assert.Equal(4, provider.RangeReadCount);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_LocalDiskWriteFailure_DegradesGracefullyWithoutTerminalFailure()
        {
            using var tempDir = new TempDirectory("rcache_disk_err");
            using var memory = new StreamMemoryManager("rcache_disk_err");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_disk_err"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 4096)), serializer));
                Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                store.RemoteTier!.ReadCacheForTests!.OnBeforeLocalWriteForTests = _ => throw new IOException("Simulated local disk full.");

                var payload = await tree.ReadAsync(1, serializer);
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, payload.Data);
                Assert.Null(store.TerminalFailure);
                Assert.Equal(0L, store.RemoteTier.ReadCacheBytes);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_BypassForDirectAndCommitWalk_DoesNotPopulateOnMiss_ButServesHit()
        {
            using var tempDir = new TempDirectory("rcache_bypass");
            using var memory = new StreamMemoryManager("rcache_bypass");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_bypass"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Blob 1: keys 1..2 (tested with bypass on cold miss).
                tree.WriteDirect(1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 2048)), serializer));
                tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 2048)), serializer));
                Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                // Blob 2: keys 3..4 (warmed by ordinary read, then read via ReadOwnedBatchAsync).
                tree.Write(3, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(3, 1, 2048)), serializer));
                tree.Write(4, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(4, 1, 2048)), serializer));
                Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                // Cold ReadAndFreeDirectAsync and ReadOwnedBatchAsync must NOT populate cache.
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAndFreeDirectAsync(1, serializer)).Data);
                Assert.Equal(0L, store.RemoteTier!.ReadCacheBytes);

                var ownedCold = new OwnedSpillBytes[1];
                Assert.Equal(1, await tree.ReadOwnedBatchAsync(new long[] { 2 }, new long[] { 1 }, ownedCold));
                SpillStoreTestHelpers.AssertKeyStampedPayload(2, ownedCold[0].Memory.ToArray());
                ownedCold[0].Dispose();
                Assert.Equal(0L, store.RemoteTier.ReadCacheBytes);

                // Warm blob 2 via normal read, then verify ReadOwnedBatchAsync gets a free cache hit.
                provider.ClearRangeReads();
                SpillStoreTestHelpers.AssertKeyStampedPayload(3, (await tree.ReadAsync(3, serializer)).Data);
                Assert.Equal(1, provider.RangeReadCount);
                Assert.True(store.RemoteTier.ReadCacheBytes > 0);

                var ownedWarm = new OwnedSpillBytes[1];
                Assert.Equal(1, await tree.ReadOwnedBatchAsync(new long[] { 4 }, new long[] { 1 }, ownedWarm));
                SpillStoreTestHelpers.AssertKeyStampedPayload(4, ownedWarm[0].Memory.ToArray());
                ownedWarm[0].Dispose();
                Assert.Equal(1, provider.RangeReadCount);
                Assert.Equal(1, store.RemoteTier.ReadCacheHitsTotal);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_Lifecycle_ScopedDirs_DeleteInvalidation_RecoveryClear_AndDeadRunCleanup()
        {
            using var tempDir = new TempDirectory("rcache_lifecycle");
            using var memory = new StreamMemoryManager("rcache_lifecycle");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider1 = new RecordingRangeProvider();
            using var provider2 = new RecordingRangeProvider();

            string cacheDir1;
            string cacheDir2;
            string orphanRunId = "r_0000000000000001_deadbeefdeadbeefdeadbeefdeadbeef";
            string journalLessOrphanRunId = "r_0000000000000002_cafebabecafebabecafebabecafebabe";
            string spillStreamName = SpillRemoteTier.BuildSpillStreamName("stream_a");
            string orphanCacheDir = SpillRemoteReadCache.GetCacheDirectoryPath(tempDir.Path, spillStreamName, orphanRunId);
            string journalLessOrphanCacheDir = SpillRemoteReadCache.GetCacheDirectoryPath(tempDir.Path, spillStreamName, journalLessOrphanRunId);
            Directory.CreateDirectory(orphanCacheDir);
            File.WriteAllBytes(Path.Combine(orphanCacheDir, "stale.bin"), new byte[64]);
            Directory.CreateDirectory(journalLessOrphanCacheDir);
            File.WriteAllBytes(Path.Combine(journalLessOrphanCacheDir, "stale2.bin"), new byte[64]);

            // Pair orphanRunId with a dead local run journal; leave journalLessOrphanRunId without a journal.
            string orphanJournalPath = Path.Combine(tempDir.Path, $"spill_remote_{spillStreamName}_{orphanRunId}.journal");
            string journalJson = System.Text.Json.JsonSerializer.Serialize(new
            {
                Magic = "FLOWTIDE_SPILL_REMOTE_JOURNAL",
                Version = 1,
                SpillStreamName = spillStreamName,
                RunId = orphanRunId,
                ProviderTypeName = typeof(RecordingRangeProvider).FullName,
                BackendHint = string.Empty,
                SweepEligible = true,
                PendingFileIds = Array.Empty<ulong>()
            });
            File.WriteAllText(orphanJournalPath, journalJson);

            var store2 = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider2,
                    RemoteReadCacheBytes = 2 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill_b.bin"),
                streamName: "stream_b");
            try
            {
                cacheDir2 = store2.RemoteTier!.ReadCacheForTests!.CacheDirectoryForTests;
                // Cache directory is created lazily on first remote cache fill, not during construction.
                Assert.False(Directory.Exists(cacheDir2));
                using (var tree2 = store2.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    tree2.Write(10, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(10, 1, 2048)), serializer));
                    Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store2, tree2));
                    SpillStoreTestHelpers.AssertKeyStampedPayload(10, (await tree2.ReadAsync(10, serializer)).Data);
                    Assert.True(Directory.Exists(cacheDir2));
                }

                var sweepCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var deleteInvalidated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                using (var store1 = new SpillStore(
                    allocator,
                    new SpillStoreOptions
                    {
                        LocalDirectory = tempDir.Path,
                        RemoteStorageProvider = provider1,
                        RemoteReadCacheBytes = 2 * 1024 * 1024,
                        RemoteBlobTargetBytesForTests = 64 * 1024,
                        DisableProactiveRemoteOffloadForTests = true
                    },
                    spillFilePath: Path.Combine(tempDir.Path, "spill_a.bin"),
                    streamName: "stream_a"))
                using (var tree1 = store1.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    cacheDir1 = store1.RemoteTier!.ReadCacheForTests!.CacheDirectoryForTests;
                    Assert.NotEqual(cacheDir1, cacheDir2);
                    Assert.False(Directory.Exists(cacheDir1));

                    store1.RemoteTier.OnDeadJournalSweepCompletedForTests = () => sweepCompleted.TrySetResult();
                    store1.RemoteTier.ReadCacheForTests!.OnAfterInvalidateForTests = _ => deleteInvalidated.TrySetResult();

                    tree1.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 2048)), serializer));
                    Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store1, tree1));

                    // Startup scan must remove the journal-less orphan dir immediately and dead-journal sweep removes the paired one.
                    Assert.False(Directory.Exists(journalLessOrphanCacheDir));
                    if (store1.RemoteTier.PendingDeadJournalCountForTests > 0 || Directory.Exists(orphanCacheDir))
                    {
                        await sweepCompleted.Task.WaitAsync(TestTimeout);
                    }
                    Assert.False(Directory.Exists(orphanCacheDir));

                    // Populate read cache, then verify CompleteDelete invalidates the cached blob deterministically.
                    SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree1.ReadAsync(1, serializer)).Data);
                    Assert.True(Directory.Exists(cacheDir1));
                    Assert.True(store1.RemoteTier.ReadCacheBytes > 0);

                    tree1.Free(1);
                    store1.RemoteTier.SignalWorker();
                    await deleteInvalidated.Task.WaitAsync(TestTimeout);
                    Assert.Equal(0L, store1.RemoteTier.ReadCacheBytes);

                    // Repopulate cache and verify recovery clears it.
                    tree1.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 2048)), serializer));
                    Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store1, tree1));
                    SpillStoreTestHelpers.AssertKeyStampedPayload(2, (await tree1.ReadAsync(2, serializer)).Data);
                    Assert.True(store1.RemoteTier.ReadCacheBytes > 0);

                    store1.ResetAfterRecovery();
                    Assert.Equal(0L, store1.RemoteTier.ReadCacheBytes);
                }

                // Disposing store1 removes cacheDir1 without disturbing sibling store2's cacheDir2.
                Assert.False(Directory.Exists(cacheDir1));
                Assert.True(Directory.Exists(cacheDir2));
            }
            finally
            {
                store2.Dispose();
            }

            Assert.False(Directory.Exists(cacheDir2));
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void RemoteReadCache_OptionsValidation_AndMaxLocalDiskBytesCoordination()
        {
            using var tempDir = new TempDirectory("rcache_opts");
            using var memory = new StreamMemoryManager("rcache_opts");
            var allocator = memory.CreateOperatorMemoryManager("spill");

            // Negative value rejected.
            using (var p = new MemoryFileProvider())
            {
                Assert.Throws<ArgumentOutOfRangeException>(() => new SpillStore(
                    allocator,
                    new SpillStoreOptions { LocalDirectory = tempDir.Path, RemoteStorageProvider = p, RemoteReadCacheBytes = -1 },
                    spillFilePath: Path.Combine(tempDir.Path, "neg.bin")));
            }

            // Explicit cache leaving less than minimum tile space within MaxLocalDiskBytes rejected.
            using (var p = new MemoryFileProvider())
            {
                Assert.Throws<ArgumentOutOfRangeException>(() => new SpillStore(
                    allocator,
                    new SpillStoreOptions
                    {
                        LocalDirectory = tempDir.Path,
                        RemoteStorageProvider = p,
                        MaxLocalDiskBytes = 4L * 1024 * 1024,
                        RemoteReadCacheBytes = 3L * 1024 * 1024
                    },
                    spillFilePath: Path.Combine(tempDir.Path, "toobig.bin")));
            }

            // Explicit 0 disables read cache and leaves full MaxLocalDiskBytes to tile allocator.
            using (var p = new MemoryFileProvider())
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = p,
                    MaxLocalDiskBytes = 64L * 1024 * 1024,
                    RemoteReadCacheBytes = 0
                },
                spillFilePath: Path.Combine(tempDir.Path, "zero.bin")))
            {
                Assert.Null(store.RemoteTier!.ReadCacheForTests);
                Assert.Equal(64L * 1024 * 1024, store.MaxLocalDiskBytes);
            }

            // Explicit cache subtracts cleanly from MaxLocalDiskBytes.
            using (var p = new MemoryFileProvider())
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = p,
                    MaxLocalDiskBytes = 64L * 1024 * 1024,
                    RemoteReadCacheBytes = 16L * 1024 * 1024
                },
                spillFilePath: Path.Combine(tempDir.Path, "explicit.bin")))
            {
                Assert.NotNull(store.RemoteTier!.ReadCacheForTests);
                Assert.Equal(16L * 1024 * 1024, store.RemoteTier.ReadCacheForTests!.MaxBytes);
                Assert.Equal(48L * 1024 * 1024, store.MaxLocalDiskBytes);
            }

            // Auto-sized cache carves out <= 25% of MaxLocalDiskBytes when roomy, and disables when tight.
            using (var p = new MemoryFileProvider())
            using (var roomy = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = p,
                    MaxLocalDiskBytes = 128L * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 1024 * 1024
                },
                spillFilePath: Path.Combine(tempDir.Path, "roomy.bin")))
            {
                Assert.NotNull(roomy.RemoteTier!.ReadCacheForTests);
                Assert.Equal(128L * 1024 * 1024, roomy.MaxLocalDiskBytes + roomy.RemoteTier.ReadCacheForTests!.MaxBytes);
            }

            using (var p = new MemoryFileProvider())
            using (var tight = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = p,
                    MaxLocalDiskBytes = 4L * 1024 * 1024
                },
                spillFilePath: Path.Combine(tempDir.Path, "tight.bin")))
            {
                Assert.Null(tight.RemoteTier!.ReadCacheForTests);
                Assert.Equal(4L * 1024 * 1024, tight.MaxLocalDiskBytes);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_NonRangeProvider_CachesStreamedBlobAndServesBatchTargetsFromCache()
        {
            using var tempDir = new TempDirectory("rcache_nonrange");
            using var memory = new StreamMemoryManager("rcache_nonrange");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var inner = new MemoryFileProvider();
            using var nonRange = new NonRangeProviderWrapper(inner);

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = nonRange,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_nonrange"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                for (long k = 1; k <= 6; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2048)), serializer));
                }
                Assert.Equal(6, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                nonRange.ResetReadCount();

                // First read streams the blob once into the local read cache and records remote read metrics.
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);
                Assert.Equal(1, nonRange.ReadDataFileCount);
                Assert.Equal(1, store.RemoteTier!.ReadRequestsTotal);
                Assert.True(store.RemoteTier.ReadBytesTotal > 0);

                // Batch read for the remaining 5 keys in the same blob must be served from cache with 0 extra provider calls.
                var batchResults = new SpillTestPayload?[5];
                await tree.ReadBatchAsync(new long[] { 2, 3, 4, 5, 6 }, serializer, batchResults);
                for (int i = 0; i < 5; i++)
                {
                    Assert.NotNull(batchResults[i]);
                    SpillStoreTestHelpers.AssertKeyStampedPayload(i + 2, batchResults[i]!.Data);
                }
                Assert.Equal(1, nonRange.ReadDataFileCount);
                Assert.Equal(1, store.RemoteTier.ReadCacheHitsTotal);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_ForegroundBatchFetch_NonOwedSpilledKeys_CoalescesWithoutFallbackReRead()
        {
            using var tempDir = new TempDirectory("bgcommit_nonowed_coalesce");
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "nonowed_coalesce", pageCount: 24, cachePageCount: 8, remoteReadCacheBytes: 0, remoteBlobTargetBytes: 64 * 1024);
            using var storageLifetime = storage;
            using var managerLifetime = manager;
            using var remoteLifetime = remoteProvider;

            await manager.CacheTable.ForceCleanup();
            var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
            await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);

            using (var gate = new BackgroundCommitTests.WalkGate(manager))
            {
                await client.Commit().AsTask().WaitAsync(TestTimeout);
                await gate.Blocked.WaitAsync(TestTimeout);

                var gen2Keys = new List<long>(24);
                for (int i = 0; i < 24; i++)
                {
                    long nk = client.GetNewPageId();
                    client.AddOrUpdate(nk, new CountedCachePage(5000 + i));
                    gen2Keys.Add(nk);
                }

                await manager.CacheTable.ForceCleanup();
                await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                var spilledNonOwed = gen2Keys.Where(k => spillHandle.ContainsKey(k)).ToArray();
                Assert.True(spilledNonOwed.Length >= 12, $"Expected at least 12 non-owed remote spilled keys, got {spilledNonOwed.Length}.");

                remoteProvider.ClearRangeReads();
                var results = new CountedCachePage?[spilledNonOwed.Length];
                await client.FetchUncachedBatchAsync(spilledNonOwed, results).AsTask().WaitAsync(TestTimeout);

                Assert.InRange(remoteProvider.RangeReadCount, 1, 4);

                for (int i = 0; i < spilledNonOwed.Length; i++)
                {
                    Assert.NotNull(results[i]);
                    Assert.Equal(5000 + gen2Keys.IndexOf(spilledNonOwed[i]), results[i]!.Value);
                    results[i]!.Return();
                }

                gate.Release();
            }

            await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);
        }

        [Fact]
        public async Task BackgroundCommit_ForegroundBatchFetch_LocalOnlyNonOwedKeys_DeserializedOnce()
        {
            using var tempDir = new TempDirectory("bgcommit_local_nonowed");
            var innerPersist = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var storage = new BackgroundCommitTests.RecordingStorage(innerPersist);
            var serializer = new CountedCachePageSerializer();
            var options = new StateManagerOptions
            {
                PersistentStorage = storage,
                CachePageCount = 8,
                MinCachePageCount = 8,
                BackgroundCommit = true,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(tempDir.Path, "temp") },
                SpillStoreOptions = new SpillStoreOptions
                {
                    LocalDirectory = Path.Combine(tempDir.Path, "spill"),
                    DisableRemoteSpill = true
                }
            };
            using var storageLifetime = storage;
            using var manager = new StateManagerSync<StateManagerMetadata>(
                options,
                NullLoggerFactory.Instance,
                new Meter("local_nonowed_once"),
                "local_nonowed_once",
                GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            await manager.CacheTable.StopCleanupTask();

            var client = (SyncStateClient<CountedCachePage, EmptyStorageMetadata>)await manager.CreateClientAsync<CountedCachePage, EmptyStorageMetadata>(
                "pages",
                new StateClientOptions<CountedCachePage> { ValueSerializer = serializer },
                GlobalMemoryManager.Instance);
            for (int i = 0; i < 8; i++)
            {
                client.AddOrUpdate(client.GetNewPageId(), new CountedCachePage(100 + i));
            }
            var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;

            using (var gate = new BackgroundCommitTests.WalkGate(manager))
            {
                await client.Commit().AsTask().WaitAsync(TestTimeout);
                await gate.Blocked.WaitAsync(TestTimeout);

                var nonOwedKeys = new List<long>(24);
                for (int e = 0; e < 24; e++)
                {
                    long nk = client.GetNewPageId();
                    client.AddOrUpdate(nk, new CountedCachePage(5000 + e));
                    nonOwedKeys.Add(nk);
                }
                await manager.CacheTable.ForceCleanup();
                var spilledNonOwed = nonOwedKeys.Where(k => spillHandle.ContainsKey(k)).ToArray();
                Assert.True(spilledNonOwed.Length >= 8);

                Interlocked.Exchange(ref serializer.DeserializeCount, 0);
                var results = new CountedCachePage?[spilledNonOwed.Length];
                await client.FetchUncachedBatchAsync(spilledNonOwed, results).AsTask().WaitAsync(TestTimeout);

                for (int i = 0; i < spilledNonOwed.Length; i++)
                {
                    Assert.NotNull(results[i]);
                    Assert.Equal(5000 + nonOwedKeys.IndexOf(spilledNonOwed[i]), results[i]!.Value);
                    results[i]!.Return();
                }

                Assert.Equal(spilledNonOwed.Length, Volatile.Read(ref serializer.DeserializeCount));
                gate.Release();
            }

            await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);
        }

        [Fact]
        public async Task CommitWalk_LocalToRemoteOffloadMidWalk_PrefetchesOutsideCommitLockAndCoalesces()
        {
            using var tempDir = new TempDirectory("bgcommit_midwalk_offload");
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "midwalk_offload", pageCount: 36, cachePageCount: 8, remoteReadCacheBytes: 0, remoteBlobTargetBytes: 64 * 1024);
            using var storageLifetime = storage;
            using var managerLifetime = manager;
            using var remoteLifetime = remoteProvider;

            await manager.CacheTable.ForceCleanup();
            var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
            var spilledKeys = keys.Where(k => spillHandle.ContainsKey(k)).ToList();
            Assert.True(spilledKeys.Count >= 20);

            // Keep all pages local when Commit() starts so BeginCommitWalk initially sees 0 remote blobs.
            using (var gate = new BackgroundCommitTests.WalkGate(manager))
            {
                await client.Commit().AsTask().WaitAsync(TestTimeout);
                await gate.Blocked.WaitAsync(TestTimeout);

                // Offload all spilled pages to remote storage while the commit walk is paused.
                int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                Assert.Equal(spilledKeys.Count, moved);

                remoteProvider.ClearRangeReads();
                var rangeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var rangeRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int gatedOnce = 0;
                remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                {
                    if (Interlocked.Exchange(ref gatedOnce, 1) == 0)
                    {
                        rangeEntered.TrySetResult();
                        await rangeRelease.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                gate.Release();
                await rangeEntered.Task.WaitAsync(TestTimeout);

                // Commit walk remote read must happen outside the commit-evict lock.
                bool acquired = client.CommitEvictLockForTests.Wait(0);
                if (acquired)
                {
                    client.CommitEvictLockForTests.Release();
                }
                rangeRelease.TrySetResult();
                await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);

                Assert.True(acquired);
                Assert.InRange(remoteProvider.RangeReadCount, 1, 8);
            }

            foreach (long k in keys)
            {
                Assert.Equal(1, session.TotalWriteCount(k));
            }
        }

        [Fact]
        public async Task SoftOffload_ScatterForegroundRead_UpdatesClockAndOffloadsColdScatterFirst()
        {
            using var tempDir = new TempDirectory("scatter_clock");
            using var memory = new StreamMemoryManager("scatter_clock");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            int scatterLen = SpillLayout.MaxRunPayloadBytes + 4096;
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = scatterLen + 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "scatter_clock"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                // Write two Scatter records so each allocates a ScatterPart head tile.
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, scatterLen)), serializer));
                tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, scatterLen)), serializer));
                await store.FlushAllAsync().WaitAsync(TestTimeout);
                await store.InitializeRemoteAsync().WaitAsync(TestTimeout);
                Assert.True(tree.Table.TryGet(1, out var pre1) && pre1.LocationKind == SpillLocationKind.Scatter);
                Assert.True(tree.Table.TryGet(2, out var pre2) && pre2.LocationKind == SpillLocationKind.Scatter);

                // Foreground read on scatter key 1 must mark its head tile hot while key 2 remains cold.
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);

                var outcome = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: false, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
                Assert.Equal(RemoteWorkPassOutcome.Progressed, outcome);

                // Cold scatter key 2 must have offloaded while recently read scatter key 1 stays local.
                Assert.True(tree.Table.TryGet(1, out var entry1));
                Assert.True(tree.Table.TryGet(2, out var entry2));
                Assert.Equal(SpillLocationKind.Scatter, entry1.LocationKind);
                Assert.Equal(SpillLocationKind.RemoteBlob, entry2.LocationKind);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_DownloadingFiles_CountTowardCapacity()
        {
            using var tempDir = new TempDirectory("rcache_downloading_cap");
            const int capacity = 4096;
            using var cache = new SpillRemoteReadCache(tempDir.Path, "stream", "run", capacity, null!);

            var first = await cache.TryDownloadAndReadAsync(1, capacity, 0, new byte[16], null,
                (_, _, _) => Task.FromResult(PipeReader.Create(new MemoryStream(new byte[capacity]))),
                (reader, token) => reader.ReadAsync(token),
                reader => reader.CompleteAsync(), CancellationToken.None);
            Assert.True(first.Served);
            Assert.Equal((long)capacity, cache.CurrentBytes);

            var pipe = new Pipe();
            await pipe.Writer.WriteAsync(new byte[capacity]);
            var written = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int reads = 0;
            var fill = cache.TryDownloadAndReadAsync(2, capacity, 0, new byte[16], null,
                (_, _, _) => Task.FromResult(pipe.Reader),
                async (reader, token) =>
                {
                    if (Interlocked.Increment(ref reads) == 2)
                    {
                        written.TrySetResult();
                        await release.Task.WaitAsync(token).ConfigureAwait(false);
                    }
                    return await reader.ReadAsync(token).ConfigureAwait(false);
                }, reader => reader.CompleteAsync(), CancellationToken.None).AsTask();
            try
            {
                await written.Task.WaitAsync(TestTimeout);
                long diskBytes = Directory.EnumerateFiles(cache.CacheDirectoryForTests, "*.bin")
                    .Sum(static path => new FileInfo(path).Length);
                Assert.InRange(diskBytes, 0L, (long)capacity);
            }
            finally
            {
                release.TrySetResult();
                await pipe.Writer.CompleteAsync();
                await fill.WaitAsync(TestTimeout);
            }
        }

        [Fact]
        public async Task ReadOwnedBatchAsync_LocalOnlyStore_MidBatchFailure_DisposesPopulatedBuffers()
        {
            using var memory = new StreamMemoryManager("owned_batch_local_leak");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InterceptingRawFileTransport(new InMemoryFaultRawFileTransport(4096));

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions(),
                spillFilePath: null,
                transportOverride: transport))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 2048)), serializer));
                tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 2048)), serializer));
                await store.FlushAllAsync().WaitAsync(TestTimeout);

                int readCalls = 0;
                transport.BeforeReadHook = _ =>
                {
                    if (Interlocked.Increment(ref readCalls) == 2)
                    {
                        throw new IOException("Injected mid-batch local spill read failure.");
                    }
                };

                var results = new OwnedSpillBytes[2];
                await Assert.ThrowsAsync<IOException>(async () =>
                    await tree.ReadOwnedBatchAsync(new long[] { 1, 2 }, new long[] { 1, 1 }, results));
                Assert.All(results, r => Assert.False(r.IsValid));
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadOwnedBatchAsync_VersionMismatch_ReturnsInvalidConsistentlyAcrossLocalAndRemote()
        {
            using var memory = new StreamMemoryManager("owned_batch_ver_mismatch");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            using (var localStore = new SpillStore(allocator, new SpillStoreOptions(), spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var localTree = localStore.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                localTree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 1024)), serializer));
                localTree.Write(2, 2, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 1024)), serializer));
                var res = new OwnedSpillBytes[2];
                Assert.Equal(1, await localTree.ReadOwnedBatchAsync(new long[] { 1, 2 }, new long[] { 1, 1 }, res));
                Assert.True(res[0].IsValid);
                Assert.False(res[1].IsValid);
                res[0].Dispose();
            }

            using var provider = new RecordingRangeProvider();
            using (var remoteStore = new SpillStore(
                allocator,
                new SpillStoreOptions { RemoteStorageProvider = provider, RemoteReadCacheBytes = 0, DisableProactiveRemoteOffloadForTests = true },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var remoteTree = remoteStore.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                remoteTree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 1024)), serializer));
                remoteTree.Write(2, 2, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 1024)), serializer));
                Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(remoteStore, remoteTree));
                var res = new OwnedSpillBytes[2];
                Assert.Equal(1, await remoteTree.ReadOwnedBatchAsync(new long[] { 1, 2 }, new long[] { 1, 1 }, res));
                Assert.True(res[0].IsValid);
                Assert.False(res[1].IsValid);
                res[0].Dispose();
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task SingleKeyCommitWalk_BypassesReadCacheOnMiss()
        {
            using var tempDir = new TempDirectory("rcache_single_commit");
            using var memory = new StreamMemoryManager("rcache_single_commit");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_single_commit"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 2048)), serializer));
                Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                using (var walk = tree.BeginCommitWalk(new long[] { 1 }))
                {
                    using var owned = await walk.ReadOwnedAsync(1, 1);
                    Assert.True(owned.IsValid);
                    SpillStoreTestHelpers.AssertKeyStampedPayload(1, owned.Memory.ToArray());
                }
                Assert.Equal(0L, store.RemoteTier!.ReadCacheBytes);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_DegradedDisk_BacksOffWholeBlobDownloadsAndRecreatesDeletedDir()
        {
            using var tempDir = new TempDirectory("rcache_degraded");
            using var memory = new StreamMemoryManager("rcache_degraded");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_degraded"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                for (long k = 1; k <= 4; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2048)), serializer));
                }
                Assert.Equal(4, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                var cache = store.RemoteTier!.ReadCacheForTests!;
                cache.OnBeforeLocalWriteForTests = _ => throw new IOException("Disk full");

                // First failure triggers degraded backoff so subsequent misses use small range reads instead of whole-blob GETs.
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);
                long bytesAfterFirst = store.RemoteTier.ReadBytesTotal;
                SpillStoreTestHelpers.AssertKeyStampedPayload(2, (await tree.ReadAsync(2, serializer)).Data);
                long deltaSecond = store.RemoteTier.ReadBytesTotal - bytesAfterFirst;
                Assert.True(deltaSecond < 4096, $"Expected direct range read during degraded backoff, got {deltaSecond} bytes.");

                // Clear backoff and delete cache dir; OpenCacheFile must recreate the directory and install cleanly.
                cache.OnBeforeLocalWriteForTests = null;
                cache.ClearDegradedBackoffForTests();
                if (Directory.Exists(cache.CacheDirectoryForTests))
                {
                    Directory.Delete(cache.CacheDirectoryForTests, recursive: true);
                }
                SpillStoreTestHelpers.AssertKeyStampedPayload(3, (await tree.ReadAsync(3, serializer)).Data);
                Assert.True(Directory.Exists(cache.CacheDirectoryForTests));
                Assert.True(store.RemoteTier.ReadCacheBytes > 0);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_DuplicateBatchSlots_RecordPerSlotDiagnostics()
        {
            using var tempDir = new TempDirectory("bgcommit_dup_diag");
            using var memory = new StreamMemoryManager("bgcommit_dup_diag");
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "dup_diag", pageCount: 20, cachePageCount: 8, remoteReadCacheBytes: 0, memory: memory);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                var spilledKeys = keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                Assert.True(spilledKeys.Count >= 4);

                var counters = new FlowtideDotNet.Storage.Tree.Diagnostics.PageFetchCounters();
                client.SetFetchCounters(counters, static _ => FlowtideDotNet.Storage.Tree.Diagnostics.PageFetchCounters.Leaf);

                using (var gate = new BackgroundCommitTests.WalkGate(manager))
                {
                    await client.Commit().AsTask().WaitAsync(TestTimeout);
                    await gate.Blocked.WaitAsync(TestTimeout);

                    var fetchKeys = new long[] { spilledKeys[0], spilledKeys[0], spilledKeys[1], spilledKeys[1] };
                    var results = new CountedCachePage?[fetchKeys.Length];
                    await client.FetchUncachedBatchAsync(fetchKeys, results).AsTask().WaitAsync(TestTimeout);

                    var counts = counters.Read(FlowtideDotNet.Storage.Tree.Diagnostics.PageFetchCounters.Leaf);
                    Assert.Equal(2, counts.SpillReads);
                    Assert.Equal(2, counts.SharedCacheHits);
                    foreach (var r in results)
                    {
                        r!.Return();
                    }

                    gate.Release();
                }

                await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CommitWalk_PrefetchWindow_RetriesAfterFailureAndHandlesMidAwaitDispose()
        {
            using var memory = new StreamMemoryManager("commit_walk_retry");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                for (long k = 1; k <= 4; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2048)), serializer));
                }
                Assert.Equal(4, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                var keys = new long[] { 1, 2, 3, 4 };
                using (var walk = tree.BeginCommitWalk(keys))
                {
                    using var cts = new CancellationTokenSource();
                    cts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await walk.PrepareAsync(0, cts.Token));

                    // Retrying PrepareAsync(0) after cancellation must still fetch the window rather than skipping it.
                    provider.ClearRangeReads();
                    await walk.PrepareAsync(0);
                    Assert.True(provider.RangeReadCount >= 1);
                }

                // Disposing walk while PrepareAsync is awaiting remote I/O must not leak any prefetched buffers.
                var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                provider.OnRangeReadAsync = async (_, _, _, _) =>
                {
                    entered.TrySetResult();
                    await release.Task.ConfigureAwait(false);
                };

                var walk2 = tree.BeginCommitWalk(keys);
                var prepTask = walk2.PrepareAsync(0).AsTask();
                await entered.Task.WaitAsync(TestTimeout);
                walk2.Dispose();
                release.TrySetResult();
                await prepTask.WaitAsync(TestTimeout);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void RemoteReadCache_BareFilenameSpillPath_ResolvesDirectoryConsistently()
        {
            using var memory = new StreamMemoryManager("rcache_bare_filename");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            using var provider = new MemoryFileProvider();
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    MaxLocalDiskBytes = 64L * 1024 * 1024,
                    RemoteReadCacheBytes = 16L * 1024 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: "bare_spill_filename.bin",
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                Assert.NotNull(store.RemoteTier!.ReadCacheForTests);
                Assert.Equal(16L * 1024 * 1024, store.RemoteTier.ReadCacheForTests!.MaxBytes);
                Assert.Equal(48L * 1024 * 1024, store.MaxLocalDiskBytes);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_UnderScratchPressure_FallsBackToRangeReadWithoutStarvingDeclinableWrites()
        {
            using var tempDir = new TempDirectory("rcache_scratch_budget");
            using var memory = new StreamMemoryManager("rcache_scratch_budget");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    ScratchBytes = 32 * 1024,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_scratch_budget"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                for (long k = 1; k <= 4; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 12 * 1024)), serializer));
                }
                Assert.Equal(4, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                // Hold over 75% of scratch so cache population declines while leaving headroom for a declinable eviction write.
                var held = new List<SpillPooledBuffer>();
                try
                {
                    long targetHold = (store.ScratchPool.BudgetBytes * 3L) / 4L;
                    while (store.ScratchPool.InUseBytes < targetHold && store.ScratchPool.TryRent(64 * 1024, allowOutOfBudget: false, out var buf))
                    {
                        held.Add(buf);
                    }

                    provider.ClearRangeReads();
                    SpillStoreTestHelpers.AssertKeyStampedPayload(1, (await tree.ReadAsync(1, serializer)).Data);
                    Assert.Equal(0L, store.RemoteTier!.ReadCacheBytes);
                    Assert.Equal(1, provider.RangeReadCount);
                    Assert.True(store.RemoteTier.ReadBytesTotal < 16 * 1024);

                    // A declinable spill write must still succeed in the remaining scratch headroom.
                    using (CodecWorkspacePool.EnterDeclinableScope())
                    {
                        tree.Write(99, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(99, 1, 8 * 1024)), serializer));
                    }
                    SpillStoreTestHelpers.AssertKeyStampedPayload(99, (await tree.ReadAsync(99, serializer)).Data);
                }
                finally
                {
                    foreach (var b in held)
                    {
                        b.Dispose();
                    }
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        private sealed class SpuriousCancelPipeProvider : IReservoirStorageProvider
        {
            private readonly MemoryFileProvider _inner;
            public SpuriousCancelPipeProvider(MemoryFileProvider inner) => _inner = inner;
            public bool SupportsFileListing => _inner.SupportsFileListing;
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
            public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken ct = default) => _inner.WriteDataFileAsync(fileId, crc64, size, isBundled, data, ct);
            public Task DeleteDataFileAsync(ulong fileId, CancellationToken ct = default) => _inner.DeleteDataFileAsync(fileId, ct);
            public Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken ct = default)
            {
                var pipe = new Pipe();
                pipe.Reader.CancelPendingRead();
                return Task.FromResult(pipe.Reader);
            }
            public ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken ct = default) where T : ICacheObject => _inner.ReadAsync(fileId, offset, length, crc32, stateSerializer, ct);
            public ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken ct = default) => _inner.GetMemoryAsync(fileId, offset, length, crc32, ct);
            public void Dispose() => _inner.Dispose();
        }

        [Fact]
        public async Task RemoteReadCache_NonRangeProvider_SpuriousPipeCancel_ThrowsIoExceptionAndRecordsFailure()
        {
            using var tempDir = new TempDirectory("rcache_spurious_cancel");
            using var memory = new StreamMemoryManager("rcache_spurious_cancel");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var inner = new MemoryFileProvider();
            using var provider = new SpuriousCancelPipeProvider(inner);

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    LocalDirectory = tempDir.Path,
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 4 * 1024 * 1024,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: Path.Combine(tempDir.Path, "spill.bin"),
                streamName: "rcache_spurious_cancel"))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 2048)), serializer));
                Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                await Assert.ThrowsAsync<IOException>(async () => await tree.ReadAsync(1, serializer));
                Assert.True(store.RemoteTier!.FailuresTotal >= 1);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadOwnedBatchAsync_TwoAlreadyFaultedSiblingGroups_BothExceptionsObserved()
        {
            using var memory = new StreamMemoryManager("owned_batch_dual_fault");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();
            var unobserved = new ConcurrentBag<Exception>();
            EventHandler<UnobservedTaskExceptionEventArgs> handler = (_, e) =>
            {
                if (e.Exception.Flatten().InnerExceptions.Any(static ex => ex.Message.Contains("dual-group-fault", StringComparison.Ordinal)))
                {
                    unobserved.Add(e.Exception);
                    e.SetObserved();
                }
            };
            TaskScheduler.UnobservedTaskException += handler;
            try
            {
                using (var store = new SpillStore(
                    allocator,
                    new SpillStoreOptions
                    {
                        RemoteStorageProvider = provider,
                        RemoteReadCacheBytes = 0,
                        RemoteBlobTargetBytesForTests = 8 * 1024,
                        DisableProactiveRemoteOffloadForTests = true
                    },
                    spillFilePath: null,
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 6000)), serializer));
                    tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 6000)), serializer));
                    Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree, targetBytesOverride: 8 * 1024));

                    int arrived = 0;
                    var bothReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    provider.OnRangeReadAsync = async (_, _, _, _) =>
                    {
                        if (Interlocked.Increment(ref arrived) == 2)
                        {
                            bothReady.TrySetResult();
                        }
                        await bothReady.Task.WaitAsync(TestTimeout).ConfigureAwait(false);
                        throw new IOException("Injected dual-group-fault");
                    };

                    var results = new OwnedSpillBytes[2];
                    await Assert.ThrowsAsync<IOException>(async () =>
                        await tree.ReadOwnedBatchAsync(new long[] { 1, 2 }, new long[] { 1, 1 }, results).AsTask().WaitAsync(TestTimeout));
                }

                for (int g = 0; g < 4; g++)
                {
                    GC.Collect();
                    GC.WaitForPendingFinalizers();
                }
                Assert.Empty(unobserved);
                Assert.Equal(0L, memory.GetAllocatedMemory());
            }
            finally
            {
                TaskScheduler.UnobservedTaskException -= handler;
            }
        }

        [Fact]
        public async Task ReadBatchAsync_SiblingGroupFaultsWhileFirstInFlight_PropagatesIoException()
        {
            using var memory = new StreamMemoryManager("batch_sibling_fault_prop");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 8 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 6000)), serializer));
                tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 6000)), serializer));
                Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree, targetBytesOverride: 8 * 1024));

                Assert.True(tree.Table.TryGet(1, out var e1));
                Assert.True(tree.Table.TryGet(2, out var e2));
                Assert.NotEqual(e1.Location, e2.Location);
                Assert.True(store.RemoteTier!.TryPin(e1.Location, e1.ChunkGeneration, out ulong fileId1, out _));
                store.RemoteTier.Unpin(e1.Location, e1.ChunkGeneration);
                Assert.True(store.RemoteTier.TryPin(e2.Location, e2.ChunkGeneration, out ulong fileId2, out _));
                store.RemoteTier.Unpin(e2.Location, e2.ChunkGeneration);
                ulong firstBlobFileId = Math.Min(fileId1, fileId2);

                var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                provider.OnRangeReadAsync = async (fileId, _, _, ct) =>
                {
                    if (fileId == firstBlobFileId)
                    {
                        firstEntered.TrySetResult();
                        await Task.Delay(Timeout.Infinite, ct).ConfigureAwait(false);
                    }
                    else
                    {
                        await firstEntered.Task.WaitAsync(TestTimeout).ConfigureAwait(false);
                        throw new IOException("Injected sibling group storage fault");
                    }
                };

                var results = new SpillTestPayload?[2];
                await Assert.ThrowsAsync<IOException>(async () =>
                    await tree.ReadBatchAsync(new long[] { 1, 2 }, serializer, results, CancellationToken.None).AsTask().WaitAsync(TestTimeout));
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_OversizedProviderStream_DoesNotExceedReservedDiskBytes()
        {
            using var tempDir = new TempDirectory("rcache_oversized_stream");
            const int capacity = 4096;
            using var cache = new SpillRemoteReadCache(tempDir.Path, "stream", "run", capacity, null);
            int streamFailures = 0;
            long maxObservedDiskBytes = 0;

            var pipe = new Pipe();
            await pipe.Writer.WriteAsync(new byte[capacity]);
            int reads = 0;

            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await cache.TryDownloadAndReadAsync(
                    1,
                    capacity,
                    0,
                    new byte[16],
                    null,
                    (_, _, _) => Task.FromResult(pipe.Reader),
                    async (reader, token) =>
                    {
                        int n = Interlocked.Increment(ref reads);
                        if (n == 2)
                        {
                            long duringBytes = Directory.Exists(cache.CacheDirectoryForTests)
                                ? Directory.EnumerateFiles(cache.CacheDirectoryForTests, "*.bin").Sum(static p => new FileInfo(p).Length)
                                : 0L;
                            maxObservedDiskBytes = Math.Max(maxObservedDiskBytes, duringBytes);
                            await pipe.Writer.WriteAsync(new byte[capacity], token).ConfigureAwait(false);
                            await pipe.Writer.CompleteAsync().ConfigureAwait(false);
                        }
                        return await reader.ReadAsync(token).ConfigureAwait(false);
                    },
                    reader => reader.CompleteAsync(),
                    CancellationToken.None,
                    () => Interlocked.Increment(ref streamFailures)));

            Assert.Equal(1, streamFailures);
            Assert.Equal(0L, cache.CurrentBytes);
            Assert.InRange(maxObservedDiskBytes, 0L, (long)capacity);
            long diskBytes = Directory.Exists(cache.CacheDirectoryForTests)
                ? Directory.EnumerateFiles(cache.CacheDirectoryForTests, "*.bin").Sum(static p => new FileInfo(p).Length)
                : 0L;
            Assert.Equal(0L, diskBytes);
        }

        [Fact]
        public async Task RemoteReadCache_ConcurrentFillWaitsForEvictedHandleClose_WithinCapacity()
        {
            using var tempDir = new TempDirectory("rcache_evict_close_cap");
            const int capacity = 8192;
            using var cache = new SpillRemoteReadCache(tempDir.Path, "stream", "run", capacity, null);

            var first = await cache.TryDownloadAndReadAsync(
                1,
                capacity,
                0,
                new byte[16],
                null,
                (_, _, _) => Task.FromResult(PipeReader.Create(new MemoryStream(new byte[capacity]))),
                (reader, token) => reader.ReadAsync(token),
                reader => reader.CompleteAsync(),
                CancellationToken.None);
            Assert.True(first.Served);
            Assert.Equal((long)capacity, cache.CurrentBytes);

            var evictCloseEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var evictCloseRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int gatedOnce = 0;
            cache.OnBeforeCloseEvictedHandlesForTests = () =>
            {
                if (Interlocked.Exchange(ref gatedOnce, 1) == 0)
                {
                    evictCloseEntered.TrySetResult();
                    evictCloseRelease.Task.Wait(TestTimeout);
                }
            };

            var fillB = Task.Run(() => cache.TryDownloadAndReadAsync(
                2,
                capacity / 2,
                0,
                new byte[16],
                null,
                (_, _, _) => Task.FromResult(PipeReader.Create(new MemoryStream(new byte[capacity / 2]))),
                (reader, token) => reader.ReadAsync(token),
                reader => reader.CompleteAsync(),
                CancellationToken.None).AsTask());

            try
            {
                await evictCloseEntered.Task.WaitAsync(TestTimeout);

                // While fill B's evicted 8192-byte file handle is still open on disk, fill C must not open a new file.
                var fillC = await cache.TryDownloadAndReadAsync(
                    3,
                    capacity / 2,
                    0,
                    new byte[16],
                    null,
                    (_, _, _) => Task.FromResult(PipeReader.Create(new MemoryStream(new byte[capacity / 2]))),
                    (reader, token) => reader.ReadAsync(token),
                    reader => reader.CompleteAsync(),
                    CancellationToken.None);
                Assert.False(fillC.Served);

                long diskBytesDuringClose = Directory.EnumerateFiles(cache.CacheDirectoryForTests, "*.bin")
                    .Sum(static p => new FileInfo(p).Length);
                Assert.InRange(diskBytesDuringClose, 0L, (long)capacity);
            }
            finally
            {
                evictCloseRelease.TrySetResult();
            }

            var resB = await fillB.WaitAsync(TestTimeout);
            Assert.True(resB.Served);
            Assert.Equal((long)(capacity / 2), cache.CurrentBytes);
            long diskBytesAfter = Directory.EnumerateFiles(cache.CacheDirectoryForTests, "*.bin")
                .Sum(static p => new FileInfo(p).Length);
            Assert.InRange(diskBytesAfter, 0L, (long)capacity);
        }

        [Fact]
        public async Task CommitWalk_OffloadAfterPrepare_DefersRemoteReadOutsideCommitLock()
        {
            using var tempDir = new TempDirectory("bgcommit_offload_after_prep");
            using var memory = new StreamMemoryManager("bgcommit_offload_after_prep");
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "offload_after_prep", pageCount: 36, cachePageCount: 8, remoteReadCacheBytes: 0, remoteBlobTargetBytes: 64 * 1024, memory: memory);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                var spilledKeys = keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                Assert.True(spilledKeys.Count >= 20);

                var rangeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var rangeRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int offloadedOnce = 0;
                int gatedReadOnce = 0;

                // After PrepareAsync finishes on the first local spilled key, offload all pages to remote before m_commitEvictLock is taken.
                client.OnAfterCommitWalkPrepareForTests = async (k, attempt) =>
                {
                    if (attempt == 0 && spillHandle.ContainsKey(k) && Interlocked.Exchange(ref offloadedOnce, 1) == 0)
                    {
                        Assert.True(spillHandle.ContainsKey(k));
                        int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle).ConfigureAwait(false);
                        Assert.Equal(spilledKeys.Count, moved);
                        remoteProvider.ClearRangeReads();
                        remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                        {
                            if (Interlocked.Exchange(ref gatedReadOnce, 1) == 0)
                            {
                                rangeEntered.TrySetResult();
                                await rangeRelease.Task.WaitAsync(ct).ConfigureAwait(false);
                            }
                        };
                    }
                };

                await client.Commit().AsTask().WaitAsync(TestTimeout);
                await rangeEntered.Task.WaitAsync(TestTimeout);

                // The deferred remote prefetch must run outside the commit-evict lock.
                bool acquired = client.CommitEvictLockForTests.Wait(0);
                if (acquired)
                {
                    client.CommitEvictLockForTests.Release();
                }
                rangeRelease.TrySetResult();
                await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);

                Assert.True(acquired);
                Assert.InRange(remoteProvider.RangeReadCount, 1, 8);
                foreach (long k in keys)
                {
                    Assert.Equal(1, session.TotalWriteCount(k));
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CommitWalk_InRamKeysOffloadedMidWindow_PrefetchesNewRemoteKeysWithoutRedownloadingExistingWindow()
        {
            using var memory = new StreamMemoryManager("commit_walk_inram_preserve");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 64 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                for (long k = 1; k <= 4; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2048)), serializer));
                }
                Assert.Equal(4, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                provider.ClearRangeReads();

                // Keys 1..4 are remote spilled; keys 5..8 start as in-RAM pending keys (-1 expected spill version).
                var expectedVersions = new Dictionary<long, long>
                {
                    [1] = 1, [2] = 1, [3] = 1, [4] = 1,
                    [5] = -1, [6] = -1, [7] = -1, [8] = -1
                };
                var keys = new long[] { 1, 2, 3, 4, 5, 6, 7, 8 };

                using (var walk = tree.BeginCommitWalk(keys, k => expectedVersions[k]))
                {
                    // Local/in-RAM keys precede remote keys in walk order; offload key 5 first so PrepareAsync(0) covers [0..8) with keys 6..8 still in RAM.
                    long firstInRamKey = walk.OrderedKeys.Span[0];
                    tree.Write(firstInRamKey, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(firstInRamKey, 1, 2048)), serializer));
                    expectedVersions[firstInRamKey] = 1;
                    Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                    provider.ClearRangeReads();

                    await walk.PrepareAsync(0);
                    // Fetches blob 2 (firstInRamKey) and blob 1 (keys 1..4) in 2 remote reads while recording in-RAM keys 6..8 as unfetched.
                    Assert.Equal(2, provider.RangeReadCount);

                    // Consume index 0, leaving keys 1..4 prefetched in the current window.
                    using (var owned0 = await walk.ReadOwnedAsync(firstInRamKey, 1))
                    {
                        Assert.True(owned0.IsValid);
                        SpillStoreTestHelpers.AssertKeyStampedPayload(firstInRamKey, owned0.Memory.ToArray());
                    }

                    // Spill and offload the remaining in-RAM keys into a third remote blob while keys 1..4 remain prefetched.
                    int remainingOffloaded = 0;
                    for (long k = 5; k <= 8; k++)
                    {
                        if (k == firstInRamKey)
                        {
                            continue;
                        }
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 2048)), serializer));
                        expectedVersions[k] = 1;
                        remainingOffloaded++;
                    }
                    Assert.Equal(remainingOffloaded, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                    await walk.PrepareAsync(1);
                    // Only the newly-remote blob should have been fetched; already-prefetched keys 1..4 must not be re-downloaded.
                    Assert.Equal(3, provider.RangeReadCount);

                    for (int i = 1; i < walk.OrderedKeys.Length; i++)
                    {
                        long k = walk.OrderedKeys.Span[i];
                        using var owned = await walk.ReadOwnedAsync(k, 1);
                        Assert.True(owned.IsValid);
                        SpillStoreTestHelpers.AssertKeyStampedPayload(k, owned.Memory.ToArray());
                    }
                    Assert.Equal(3, provider.RangeReadCount);
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CommitWalk_PrefetchWindow_LeavesScratchAvailableForDeclinableWrites()
        {
            using var memory = new StreamMemoryManager("commit_walk_scratch_headroom");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();

            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    ScratchBytes = 512 * 1024,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 256 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                const int KeyCount = 32;
                for (long k = 1; k <= KeyCount; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 16 * 1024)), serializer));
                }
                Assert.Equal(KeyCount, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                var keys = Enumerable.Range(1, KeyCount).Select(static i => (long)i).ToArray();
                // Pre-hold 37.5% of scratch so both the 50% headroom cap and Budget/4 cap are individually exercised.
                var held = new List<SpillPooledBuffer>();
                try
                {
                    Assert.True(store.ScratchPool.TryRent(128 * 1024, allowOutOfBudget: false, out var b1));
                    held.Add(b1);
                    Assert.True(store.ScratchPool.TryRent(64 * 1024, allowOutOfBudget: false, out var b2));
                    held.Add(b2);
                    long heldBytes = store.ScratchPool.InUseBytes;

                    using (var walk = tree.BeginCommitWalk(keys))
                    {
                        await walk.PrepareAsync(0);
                        Assert.True(store.ScratchPool.InUseBytes <= store.ScratchPool.BudgetBytes / 2L);
                        Assert.True(store.ScratchPool.InUseBytes - heldBytes <= store.ScratchPool.BudgetBytes / 4L);

                        // While the prefetched commit-walk window is held open, a declinable spill write must succeed.
                        using (CodecWorkspacePool.EnterDeclinableScope())
                        {
                            tree.Write(999, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(999, 1, 16 * 1024)), serializer));
                        }
                        SpillStoreTestHelpers.AssertKeyStampedPayload(999, (await tree.ReadAsync(999, serializer)).Data);
                    }
                }
                finally
                {
                    foreach (var b in held)
                    {
                        b.Dispose();
                    }
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task FileCacheSpillTree_ReadOwnedBatchAsync_SkipsVersionMismatchWithoutThrowing()
        {
            using var tempDir = new TempDirectory("filecache_owned_batch_ver");
            using var memory = new StreamMemoryManager("filecache_owned_batch_ver");
            var allocator = memory.CreateOperatorMemoryManager("filecache");
            var serializer = new SpillTestPayloadSerializer();

            using (var fileCache = new FileCache.FileCache(new FileCacheOptions { DirectoryPath = tempDir.Path }, "test", allocator))
            using (var tree = new FileCacheSpillTree(fileCache))
            {
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 1024)), serializer));
                tree.Write(2, 2, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 1024)), serializer));

                var results = new OwnedSpillBytes[3];
                int read = await ((ISpillTree)tree).ReadOwnedBatchAsync(new long[] { 1, 2, 3 }, new long[] { 1, 1, 1 }, results);
                Assert.Equal(1, read);
                Assert.True(results[0].IsValid);
                SpillStoreTestHelpers.AssertKeyStampedPayload(1, results[0].Memory.ToArray());
                Assert.False(results[1].IsValid);
                Assert.False(results[2].IsValid);
                results[0].Dispose();
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_ForegroundBatchFetch_MidFlightMutationsAndSerializerFailure_BalancesAllRents()
        {
            using var tempDir = new TempDirectory("bgcommit_midflight_mut");
            using var memory = new StreamMemoryManager("bgcommit_midflight_mut");
            var serializer = new CountedCachePageSerializer();
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "midflight_mut", pageCount: 36, cachePageCount: 8, remoteReadCacheBytes: 0, remoteBlobTargetBytes: 64 * 1024, memory: memory, serializer: serializer);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                var spilledKeys = keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                Assert.Equal(spilledKeys.Count, moved);
                Assert.True(spilledKeys.Count >= 12);

                using (var gate = new BackgroundCommitTests.WalkGate(manager))
                {
                    await client.Commit().AsTask().WaitAsync(TestTimeout);
                    await gate.Blocked.WaitAsync(TestTimeout);

                    // Create non-owed generation-2 pages, spill and offload them.
                    var gen2Keys = new List<long>();
                    for (int e = 0; e < 24; e++)
                    {
                        long nk = client.GetNewPageId();
                        client.AddOrUpdate(nk, new CountedCachePage(6000 + e));
                        gen2Keys.Add(nk);
                    }
                    await manager.CacheTable.ForceCleanup();
                    await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                    var spilledNonOwed = gen2Keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                    Assert.True(spilledNonOwed.Count >= 10);

                    // Keep a live cached page to verify rent balancing across faults.
                    long cachedKey = client.GetNewPageId();
                    var cachedPage = new CountedCachePage(7777);
                    client.AddOrUpdate(cachedKey, cachedPage);
                    int cachedRentBefore = cachedPage.RentCount;

                    // Part 1: Delete an owed key between snapshot and publication while ReadOwnedBatchAsync is in flight.
                    long owedDelKey = spilledKeys[0];
                    long owedKeepKey = spilledKeys[1];
                    int delPersistentReads = 0;
                    session.BeforeRead = k =>
                    {
                        if (k == owedDelKey)
                        {
                            Interlocked.Increment(ref delPersistentReads);
                        }
                    };
                    var entered1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var release1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int gate1 = 0;
                    remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                    {
                        if (Interlocked.Exchange(ref gate1, 1) == 0)
                        {
                            entered1.TrySetResult();
                            await release1.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };
                    var res1 = new CountedCachePage?[2];
                    var task1 = client.FetchUncachedBatchAsync(new long[] { owedDelKey, owedKeepKey }, res1).AsTask();
                    await entered1.Task.WaitAsync(TestTimeout);
                    client.Delete(owedDelKey);
                    release1.TrySetResult();
                    await task1.WaitAsync(TestTimeout);
                    session.BeforeRead = null;
                    // Deleting mid-flight must prevent spill admission (falling back to GetValue persistent read) while preserving gen-1 write and delete state.
                    Assert.Equal(1, Volatile.Read(ref delPersistentReads));
                    Assert.NotNull(res1[0]);
                    Assert.Equal(keys.IndexOf(owedDelKey) + 100, res1[0]!.Value);
                    res1[0]!.Return();
                    Assert.True(client.IsDeletedForTests(owedDelKey));
                    Assert.NotNull(res1[1]);
                    Assert.Equal(keys.IndexOf(owedKeepKey) + 100, res1[1]!.Value);
                    res1[1]!.Return();
                    Assert.Equal(1, session.TotalWriteCount(owedDelKey));

                    // Part 2: Delete an unpersisted non-owed key between snapshot and publication; batch must reject admission and clean up sibling rents.
                    long nonOwedDelKey = spilledNonOwed[0];
                    long nonOwedKeepKey = spilledNonOwed[1];
                    var entered2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var release2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int gate2 = 0;
                    remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                    {
                        if (Interlocked.Exchange(ref gate2, 1) == 0)
                        {
                            entered2.TrySetResult();
                            await release2.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };
                    var res2 = new CountedCachePage?[2];
                    var task2 = client.FetchUncachedBatchAsync(new long[] { nonOwedDelKey, nonOwedKeepKey }, res2).AsTask();
                    await entered2.Task.WaitAsync(TestTimeout);
                    client.Delete(nonOwedDelKey);
                    release2.TrySetResult();
                    await Assert.ThrowsAsync<FlowtidePersistentStorageException>(() => task2.WaitAsync(TestTimeout));
                    Assert.All(res2, r => Assert.Null(r));
                    Assert.True(client.IsDeletedForTests(nonOwedDelKey));

                    // Part 3: Modify a non-owed key between snapshot and publication; batch must reject without leaking rents.
                    long nonOwedModKey = spilledNonOwed[2];
                    long nonOwedSiblingKey = spilledNonOwed[3];
                    var entered3 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var release3 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int gate3 = 0;
                    remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                    {
                        if (Interlocked.Exchange(ref gate3, 1) == 0)
                        {
                            entered3.TrySetResult();
                            await release3.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };
                    var res3 = new CountedCachePage?[2];
                    var task3 = client.FetchUncachedBatchAsync(new long[] { nonOwedModKey, nonOwedSiblingKey }, res3).AsTask();
                    await entered3.Task.WaitAsync(TestTimeout);
                    client.AddOrUpdate(nonOwedModKey, new CountedCachePage(8123));
                    release3.TrySetResult();
                    await Assert.ThrowsAsync<InvalidOperationException>(() => task3.WaitAsync(TestTimeout));
                    Assert.All(res3, r => Assert.Null(r));

                    // Part 4: Serializer throws mid-batch after successful cached, owed, duplicate owed, and non-owed slots.
                    remoteProvider.OnRangeReadAsync = null;
                    long owedOk = spilledKeys[2];
                    long owedFail = spilledKeys[3];
                    int owedFailVal = keys.IndexOf(owedFail) + 100;
                    serializer.OnDeserialize = p =>
                    {
                        if (p.Value == owedFailVal)
                        {
                            p.Return();
                            throw new InvalidDataException("Injected owed serializer failure.");
                        }
                        return p;
                    };
                    var res4 = new CountedCachePage?[4];
                    await Assert.ThrowsAsync<InvalidDataException>(async () =>
                        await client.FetchUncachedBatchAsync(new long[] { cachedKey, owedOk, owedOk, owedFail }, res4).AsTask().WaitAsync(TestTimeout));
                    Assert.All(res4, r => Assert.Null(r));
                    Assert.Equal(cachedRentBefore, cachedPage.RentCount);

                    long owedOk2 = spilledKeys[4];
                    long nonOwedOk = spilledNonOwed[4];
                    long nonOwedFail = spilledNonOwed[5];
                    int nonOwedFailVal = 6000 + gen2Keys.IndexOf(nonOwedFail);
                    serializer.OnDeserialize = p =>
                    {
                        if (p.Value == nonOwedFailVal)
                        {
                            p.Return();
                            throw new InvalidDataException("Injected non-owed serializer failure.");
                        }
                        return p;
                    };
                    var res5 = new CountedCachePage?[5];
                    await Assert.ThrowsAsync<InvalidDataException>(async () =>
                        await client.FetchUncachedBatchAsync(new long[] { cachedKey, owedOk2, owedOk2, nonOwedOk, nonOwedFail }, res5).AsTask().WaitAsync(TestTimeout));
                    Assert.All(res5, r => Assert.Null(r));
                    Assert.Equal(cachedRentBefore, cachedPage.RentCount);

                    serializer.OnDeserialize = null;
                    gate.Release();
                }

                await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);
            }
            Assert.All(serializer.CreatedPages, p => Assert.Equal(0, p.RentCount));
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_ForegroundBatchFetch_LostOwedClaim_ReusesOwnedBytesWithoutPersistentRead()
        {
            using var tempDir = new TempDirectory("bgcommit_lost_claim");
            using var memory = new StreamMemoryManager("bgcommit_lost_claim");
            var serializer = new CountedCachePageSerializer();
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "lost_claim", pageCount: 24, cachePageCount: 8, remoteReadCacheBytes: 0, remoteBlobTargetBytes: 64 * 1024, memory: memory, serializer: serializer);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(manager.SpillStoreForTests!, spillHandle);
                var spilledKeys = keys.Where(k => spillHandle.ContainsKey(k)).ToList();
                Assert.Equal(spilledKeys.Count, moved);
                Assert.True(spilledKeys.Count >= 6);

                int persistentReads = 0;
                session.BeforeRead = _ => Interlocked.Increment(ref persistentReads);

                var walkPausedFirst = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
                var walkAllowFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var walkPausedSecond = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var walkAllowRest = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int walkStep = 0;
                manager.PageWriteHookForTests = async (_, k) =>
                {
                    if (!spillHandle.ContainsKey(k))
                    {
                        return;
                    }
                    int step = Interlocked.Increment(ref walkStep);
                    if (step == 1)
                    {
                        walkPausedFirst.TrySetResult(k);
                        await walkAllowFirst.Task.ConfigureAwait(false);
                    }
                    else if (step == 2)
                    {
                        walkPausedSecond.TrySetResult();
                        await walkAllowRest.Task.ConfigureAwait(false);
                    }
                };

                await client.Commit().AsTask().WaitAsync(TestTimeout);
                long racedKey = await walkPausedFirst.Task.WaitAsync(TestTimeout);
                long otherKey = spilledKeys.First(k => k != racedKey);

                var fetchReadEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var fetchReadRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int gatedFetch = 0;
                remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                {
                    if (Interlocked.Exchange(ref gatedFetch, 1) == 0)
                    {
                        fetchReadEntered.TrySetResult();
                        await fetchReadRelease.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                var results = new CountedCachePage?[2];
                var fetchTask = client.FetchUncachedBatchAsync(new long[] { racedKey, otherKey }, results).AsTask();
                try
                {
                    await fetchReadEntered.Task.WaitAsync(TestTimeout);

                    // Let the background walk persist racedKey while the foreground batch already holds its remote read in flight.
                    walkAllowFirst.TrySetResult();
                    await walkPausedSecond.Task.WaitAsync(TestTimeout);

                    fetchReadRelease.TrySetResult();
                    await fetchTask.WaitAsync(TestTimeout);

                    Assert.Equal(0, Volatile.Read(ref persistentReads));
                    Assert.Equal(keys.IndexOf(racedKey) + 100, results[0]!.Value);
                    Assert.Equal(keys.IndexOf(otherKey) + 100, results[1]!.Value);
                    results[0]!.Return();
                    results[1]!.Return();
                }
                finally
                {
                    walkAllowFirst.TrySetResult();
                    walkAllowRest.TrySetResult();
                    fetchReadRelease.TrySetResult();
                }

                await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);
                Assert.Equal(1, session.TotalWriteCount(racedKey));
            }
            Assert.All(serializer.CreatedPages, p => Assert.Equal(0, p.RentCount));
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CommitWalk_ConcurrentPrefetchReservation_ReadsRemoteOutsideCommitLock()
        {
            using var tempDir = new TempDirectory("bgcommit_reserved_prefetch");
            using var memory = new StreamMemoryManager("bgcommit_reserved_prefetch");
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "reserved_prefetch", pageCount: 36, cachePageCount: 8, remoteReadCacheBytes: 0, remoteBlobTargetBytes: 64 * 1024, memory: memory, scratchBytes: 512 * 1024);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var store = manager.SpillStoreForTests!;
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                Assert.True(await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, spillHandle) >= 20);

                using var otherTree = store.CreateTreeHandle(SpillPlacementClass.Committing);
                var serializer = new SpillTestPayloadSerializer();
                for (long k = 1; k <= 4; k++)
                {
                    otherTree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 24 * 1024)), serializer));
                }
                Assert.Equal(4, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, otherTree));
                using var otherWalk = otherTree.BeginCommitWalk(new long[] { 1, 2, 3, 4 });
                await otherWalk.PrepareAsync(0);
                Assert.Equal(store.ScratchPool.BudgetBytes / 4L, store.ScratchPool.InUseBytes);

                var rangeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var rangeRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int gatedOnce = 0;
                remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                {
                    if (Interlocked.Exchange(ref gatedOnce, 1) == 0)
                    {
                        rangeEntered.TrySetResult();
                        await rangeRelease.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                bool acquired = false;
                try
                {
                    await client.Commit().AsTask().WaitAsync(TestTimeout);
                    await rangeEntered.Task.WaitAsync(TestTimeout);
                    acquired = client.CommitEvictLockForTests.Wait(0);
                    if (acquired)
                    {
                        client.CommitEvictLockForTests.Release();
                    }
                }
                finally
                {
                    rangeRelease.TrySetResult();
                    await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);
                }
                Assert.True(acquired);
                foreach (long k in keys)
                {
                    Assert.Equal(1, session.TotalWriteCount(k));
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BackgroundCommit_RemoteCommitWalk_ScratchOverHalfInUse_StillReadsOutsideCommitLock()
        {
            using var tempDir = new TempDirectory("bgcommit_walk_scratch_starved");
            using var memory = new StreamMemoryManager("bgcommit_walk_scratch_starved");
            var (manager, storage, remoteProvider, client, session, keys) =
                await CreateBackgroundCommitRemoteFixtureAsync(tempDir.Path, "walk_scratch_starved", pageCount: 60, cachePageCount: 8, remoteReadCacheBytes: 0, memory: memory);
            using (storage)
            using (remoteProvider)
            using (manager)
            {
                await manager.CacheTable.ForceCleanup();
                var store = manager.SpillStoreForTests!;
                var spillHandle = (SpillTreeHandle)client.SpillTreeForTests;
                int moved = await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, spillHandle);
                Assert.True(moved >= 40, $"Expected at least 40 remote spilled pages, got {moved}.");

                // Other scratch users hold just over half the budget while the commit runs.
                var held = new List<SpillPooledBuffer>();
                try
                {
                    long targetHold = store.ScratchPool.BudgetBytes / 2L + 64 * 1024;
                    while (store.ScratchPool.InUseBytes < targetHold && store.ScratchPool.TryRent(64 * 1024, allowOutOfBudget: false, out var buf))
                    {
                        held.Add(buf);
                    }
                    Assert.True(store.ScratchPool.InUseBytes > store.ScratchPool.BudgetBytes / 2L);

                    remoteProvider.ClearRangeReads();
                    var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var readRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int gatedOnce = 0;
                    remoteProvider.OnRangeReadAsync = async (_, _, _, ct) =>
                    {
                        if (Interlocked.Exchange(ref gatedOnce, 1) == 0)
                        {
                            readEntered.TrySetResult();
                            await readRelease.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };

                    await client.Commit().AsTask().WaitAsync(TestTimeout);
                    await readEntered.Task.WaitAsync(TestTimeout);

                    // A commit walk without prefetch headroom must still not hold the commit-evict lock across a remote read.
                    bool acquired = client.CommitEvictLockForTests.Wait(0);
                    if (acquired)
                    {
                        client.CommitEvictLockForTests.Release();
                    }
                    readRelease.TrySetResult();
                    await ((StateClient)client).WaitForCommitAsync().WaitAsync(TestTimeout);

                    Assert.True(acquired);
                    foreach (long k in keys)
                    {
                        Assert.Equal(1, session.TotalWriteCount(k));
                    }
                }
                finally
                {
                    foreach (var b in held)
                    {
                        b.Dispose();
                    }
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CommitWalk_ReversedLocalKeysOffloadedBeforePrepare_LeavesScratchHeadroom()
        {
            using var memory = new StreamMemoryManager("commit_walk_reverse_scratch");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeProvider();
            using (var store = new SpillStore(
                allocator,
                new SpillStoreOptions
                {
                    RemoteStorageProvider = provider,
                    ScratchBytes = 512 * 1024,
                    RemoteReadCacheBytes = 0,
                    RemoteBlobTargetBytesForTests = 4 * 1024 * 1024,
                    DisableProactiveRemoteOffloadForTests = true
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                for (long k = 1; k <= 64; k++)
                {
                    int payloadBytes = (k & 1) == 1 ? 16 : 60 * 1024;
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadBytes)), serializer));
                }
                var keys = Enumerable.Range(0, 32).Select(static i => 63L - i * 2L).ToArray();
                using (var walk = tree.BeginCommitWalk(keys))
                {
                    Assert.Equal(keys, walk.OrderedKeys.ToArray());
                    Assert.Equal(64, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                    await walk.PrepareAsync(0);
                    Assert.True(store.ScratchPool.InUseBytes <= store.ScratchPool.BudgetBytes / 2L,
                        $"Prefetch held {store.ScratchPool.InUseBytes} in-budget bytes and {store.ScratchPool.OutOfBudgetInUseBytes} out-of-budget bytes against {store.ScratchPool.BudgetBytes} budget.");
                    Assert.Equal(0L, store.ScratchPool.OutOfBudgetInUseBytes);
                    using (CodecWorkspacePool.EnterDeclinableScope())
                    {
                        tree.Write(999, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(999, 1, 16 * 1024)), serializer));
                    }
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReadCache_RoundedDownloadBuffer_LeavesScratchForDeclinableWrites()
        {
            using var tempDir = new TempDirectory("cache_rounded_headroom");
            using var memory = new StreamMemoryManager("cache_rounded_headroom");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            const int scratchBytes = 512 * 1024;
            const int blobBytes = 300 * 1024;
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            bool rentedWriteScratch;
            long scratchDuringDownload;

            using (var scratch = new SpillBufferPool(allocator, scratchBytes))
            using (var cache = new SpillRemoteReadCache(tempDir.Path, "cache_rounded_headroom", Guid.NewGuid().ToString("N"), 1024 * 1024, scratch))
            {
                var fill = cache.TryDownloadAndReadAsync(
                    1,
                    blobBytes,
                    0,
                    new byte[16],
                    async (_, _, destination, token) =>
                    {
                        await release.Task.WaitAsync(token).ConfigureAwait(false);
                        destination.Span.Clear();
                    },
                    (_, _, _) => throw new InvalidOperationException("The range path must be used."),
                    (reader, token) => reader.ReadAsync(token),
                    reader => reader.CompleteAsync(),
                    CancellationToken.None).AsTask();
                try
                {
                    scratchDuringDownload = scratch.InUseBytes;
                    rentedWriteScratch = scratch.TryRent(4096, allowOutOfBudget: false, out var writeScratch);
                    writeScratch.Dispose();
                }
                finally
                {
                    release.TrySetResult();
                    await fill.WaitAsync(TestTimeout);
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
            Assert.True(rentedWriteScratch, $"The {blobBytes}-byte download consumed {scratchDuringDownload} of {scratchBytes} scratch bytes and prevented a declinable write.");
        }
    }
}
