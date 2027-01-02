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
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Extensions.Logging;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Per-stream unified local spill store replacing legacy <see cref="FileCache.FileCache"/>.
    /// Manages 1 MiB open/sealed write chunks per placement class, a background flusher, a local packed-tile
    /// collector with emergency-reserve forward progress, and native per-tree extendible hash tables.
    ///
    /// Strict lock ordering (never inverted):
    /// 1. Caller locks (<c>SyncStateClient.m_lock</c> / <c>m_commitEvictLock</c>) — never wait on I/O or admission here.
    /// 2. <c>_recoveryLock</c> (serializes <c>ResetAfterRecovery</c> across store, collector, and file length locks).
    /// 3. <c>_storeLock</c> (open/sealed chunk queues, flusher/lifecycle state — never held across disk I/O, codec work, or <c>_collectorLock</c>)
    ///    and <c>_collectorLock</c> (serializes packed-tile collector passes and final zero-gain capacity checks; sibling of <c>_storeLock</c>, never nested with it).
    /// 4. <c>_fileLengthLock</c> (serializing file growth, trailing-extent truncation, and teardown; never acquired while holding table or leaf locks).
    /// 5. <c>SpillTreeRegistry._lock</c> (lease acquisition/release).
    /// 6. <c>SpillTable.SyncRoot</c> (per-tree innermost table lock).
    /// 7. Leaf locks: <c>_chunkPinLock</c>, <c>SpillTileAllocator._lock</c>, <c>SpillScatterRegistry._lock</c>,
    ///    <c>SpillRemoteTier._opGateLock</c> (nesting <c>SpillRemoteBlobDirectory._lock</c>),
    ///    <c>SpillBufferPool._lock</c>, <c>SpillMetadataBudget</c>.
    /// </summary>
    internal sealed partial class SpillStore : IDisposable
    {
        private const int PlacementClassCount = 3; // Committing, EphemeralTree, StagingBuffer
        private const int MinChunkPoolBuffers = 4; // Open chunks + flusher + survivor headroom
        private const int MinScratchPoolBytes = SpillLayout.TileSizeBytes * 2;
        private const int MaxReadRetryLoops = 64;
        private const int MaxPooledScratchWriters = 16;

        private struct ChunkSlot
        {
            public SpillChunk? Chunk;
            public uint Generation;
            public bool Active;
        }

        private sealed class PooledBytesOwner : IDisposable
        {
            private SpillPooledBuffer _buffer;
            private int _disposed;

            public PooledBytesOwner(SpillPooledBuffer buffer)
            {
                _buffer = buffer;
            }

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) != 0)
                {
                    return;
                }
                _buffer.Dispose();
                _buffer = default;
            }
        }

        private sealed class StoreMetricsNode
        {
            public readonly long Id;
            public readonly string? StreamName;
            public readonly WeakReference<SpillStore> Owner;

            public StoreMetricsNode(long id, string? streamName, SpillStore owner)
            {
                Id = id;
                StreamName = streamName;
                Owner = new WeakReference<SpillStore>(owner);
            }
        }

        private sealed class SharedStoreMetricsRegistration
        {
            private readonly ConcurrentDictionary<long, StoreMetricsNode> _activeStores = new();
            private long _nextId;

            public SharedStoreMetricsRegistration(Meter meter)
            {
                meter.CreateObservableGauge("flowtide_spill_local_bytes", () => Observe(static s => s._tileAllocator.InUseTiles * SpillLayout.TileSizeBytes), "bytes");
                meter.CreateObservableGauge("flowtide_spill_local_tiles_used", () => Observe(static s => s._tileAllocator.InUseTiles));
                meter.CreateObservableGauge("flowtide_spill_local_tiles_free", () => Observe(static s => s._tileAllocator.FreeTiles));
                meter.CreateObservableCounter("flowtide_spill_local_collect_tiles_total", () => Observe(static s => Volatile.Read(ref s._collectedTilesTotal)));
                meter.CreateObservableGauge("flowtide_spill_metadata_bytes", () => Observe(static s => s._metadataBudget.LiveBytes), "bytes");
            }

            public StoreMetricsNode Register(SpillStore owner, string? streamName)
            {
                long id = Interlocked.Increment(ref _nextId);
                var node = new StoreMetricsNode(id, string.IsNullOrEmpty(streamName) ? null : streamName, owner);
                _activeStores[id] = node;
                return node;
            }

            public void Unregister(StoreMetricsNode node)
            {
                _activeStores.TryRemove(node.Id, out _);
            }

            private IEnumerable<Measurement<long>> Observe(Func<SpillStore, long> selector)
            {
                if (_activeStores.IsEmpty)
                {
                    return Array.Empty<Measurement<long>>();
                }
                List<Measurement<long>>? results = null;
                foreach (var kvp in _activeStores)
                {
                    var node = kvp.Value;
                    if (!node.Owner.TryGetTarget(out var store) || Volatile.Read(ref store._disposed) != 0)
                    {
                        _activeStores.TryRemove(kvp.Key, out _);
                        continue;
                    }
                    long val = selector(store);
                    results ??= new List<Measurement<long>>();
                    if (node.StreamName != null)
                    {
                        results.Add(new Measurement<long>(val, new KeyValuePair<string, object?>("stream", node.StreamName)));
                    }
                    else
                    {
                        results.Add(new Measurement<long>(val));
                    }
                }
                return results ?? (IEnumerable<Measurement<long>>)Array.Empty<Measurement<long>>();
            }
        }

        private static readonly ConditionalWeakTable<Meter, SharedStoreMetricsRegistration> s_storeMeterRegistrations = new();

        [ThreadStatic]
        private static SpillStore? t_inAsyncFailureCallbackStore;

        private readonly IMemoryAllocator _allocator;
        private readonly SpillStoreOptions _options;
        private string? _spillFilePath;
        private readonly bool _ownsFile;
        private readonly ILogger? _logger;
        private readonly Action<Exception>? _onTerminalFailure;
        private IRawFileTransport _transport;
        private readonly SpillMetadataBudget _metadataBudget;
        private readonly SpillBufferPool _chunkPool;
        private readonly SpillBufferPool _scratchPool;
        private readonly SpillTreeRegistry _treeRegistry;
        private readonly SpillTileAllocator _tileAllocator;
        private readonly SpillScatterRegistry _scatterRegistry;
        private readonly SpillRemoteTier? _remoteTier;
        private readonly SharedStoreMetricsRegistration? _storeMetricsRegistration;
        private readonly StoreMetricsNode? _storeMetricsNode;

        private readonly object _storeLock = new object();
        private readonly object _chunkPinLock = new object();
        private readonly object _fileLengthLock = new object();
        private readonly object _collectorLock = new object();
        private readonly object _recoveryLock = new object();
        private readonly object _detachedDrainLock = new object();
        private int _activeDetachedBatchDrains;
        private readonly SpillScratchWriter?[] _scratchWriterSlots = new SpillScratchWriter?[MaxPooledScratchWriters];
        private long _knownFileLength;

        // Open Packed chunks indexed by SpillPlacementClass (strictly 1 shared chunk per class, <= 3 MiB total).
        private readonly SpillChunk?[] _openChunks = new SpillChunk?[PlacementClassCount];

        // Sealed chunks queued for background flush (FIFO for live flushes; dead chunks reclaimed from any position first).
        private readonly List<SpillChunk> _flushQueue = new List<SpillChunk>(64);
        private int _flushingCount;
        private int _pendingAsyncFailureCallbacks;
        private long _flushCompletionSequence;
        private List<TaskCompletionSource>? _flushIdleWaiters;

        // Active chunk lookup table (slot allocation/recycling guarded by _chunkPinLock; lock-free reads via _chunkSlotSnapshot).
        private ChunkSlot[] _chunkSlots = Array.Empty<ChunkSlot>();
        private SpillChunk?[] _chunkSlotSnapshot = Array.Empty<SpillChunk?>();
        private int _chunkSlotCount;
        private readonly Stack<uint> _freeChunkIds = new Stack<uint>();

        // Flusher wake/lifecycle.
        private readonly SemaphoreSlim _flusherSignal = new SemaphoreSlim(0, int.MaxValue);
        private readonly object _chunkReturnLock = new object();
        private long _chunkReturnEpoch;
        private int _chunkReturnWaiters;
        private readonly CancellationTokenSource _shutdownCts = new CancellationTokenSource();
        private readonly Task _flusherTask;
        private readonly long _flushHighWaterBytes;
        private readonly long _flushLowWaterBytes;
        private int _flusherSignalPending;
        private int _forceFlushAll;

        // Metrics counters.
        private long _collectedTilesTotal;
        private long _flushedChunksTotal;
        private long _skippedDeadChunksTotal;
        private long _scatterFallbackRunsTotal;

        // Terminal failure / recovery / disposal state.
        private Exception? _terminalFailure;
        private long _recoveryEpoch;
        private int _recovering;
        private int _disposed;

        // Deterministic test hooks.
        internal Action<SpillChunk>? OnBeforeFlushChunkForTests { get; set; }
        internal Action<uint>? OnBeforeCollectTileWriteForTests { get; set; }
        internal Action<uint>? OnAfterCollectReadBeforeMoveForTests { get; set; }
        internal Action<SpillChunk>? OnAfterPackedReserveForTests { get; set; }
        internal Action? OnAfterFlushQueueEmptyBeforeNotifyForTests { get; set; }
        internal Action? OnBeforeRecoveryDrainForTests { get; set; }
        internal Action? OnAfterRecoveryEnterWaitForFlushesForTests { get; set; }
        internal Action? OnBeforeDisposeWaitForFlusherForTests { get; set; }
        internal Action<uint>? OnBeforeAbortReservedTileForTests { get; set; }
        internal Action? OnDeferredCapacityForTests { get; set; }
        internal Action? OnBeforeRentChunkBufferWaitForTests { get; set; }
        internal Action? OnBeforeRentChunkBufferFlusherBusyCheckForTests { get; set; }
        internal Action? OnBeforeRentChunkBufferLockForTests { get; set; }
        internal Action? OnRentChunkBufferWaitRegisteredForTests { get; set; }
        internal Action<bool>? OnAfterRentChunkBufferWaitForTests { get; set; }
        internal int RentChunkBufferWaitSliceMsForTests { get; set; } = 25;
        internal int RentChunkBufferWaitTimeoutMsForTests { get; set; } = 1000;
        internal Action? OnAfterFlushingCountZeroForTests { get; set; }
        internal Action? OnAfterRecoveryEnteredCriticalSectionForTests { get; set; }
        internal Action? OnAfterRecoveryReleasedStoreLockForTests { get; set; }
        internal Action? OnBeforeAsyncFailureCallbackFenceForTests { get; set; }
        internal Action? OnBeforeAsyncCallbackDrainForTests { get; set; }
        internal Action? OnBeforeRemotePinForTests { get; set; }
        internal Action? OnBeforeStartRemoteReadForTests { get; set; }
        internal Action? OnAfterDisposeFlusherJoinedForTests { get; set; }
        internal Action? OnForegroundScatterWaitingForFlushesForTests { get; set; }
        internal Action<SpillTileReservationOutcome>? OnAfterForegroundScatterReservationAttemptForTests { get; set; }
        internal Action? OnAfterForegroundScatterReservationCapacityExceptionForTests { get; set; }

        internal bool HasOpenChunkForTests(SpillPlacementClass placementClass)
        {
            lock (_storeLock)
            {
                return _openChunks[(int)placementClass] != null;
            }
        }

        internal static string? ResolveLocalSpillDirectory(SpillStoreOptions options, string? spillFilePath)
        {
            if (!string.IsNullOrWhiteSpace(spillFilePath))
            {
                string? dir = Path.GetDirectoryName(Path.GetFullPath(spillFilePath));
                if (!string.IsNullOrWhiteSpace(dir))
                {
                    return dir;
                }
            }
            return string.IsNullOrWhiteSpace(options.LocalDirectory) ? null : options.LocalDirectory;
        }

        private static long ResolveEffectiveRemoteReadCacheBytes(
            SpillStoreOptions options,
            bool hasRemote,
            bool hasLocalDir,
            out long allocatorMaxDiskBytes)
        {
            allocatorMaxDiskBytes = options.MaxLocalDiskBytes;
            if (!hasRemote || !hasLocalDir)
            {
                return 0;
            }

            long minTileBytes = (SpillLayout.DefaultEmergencyReserveTiles + 2L) * SpillLayout.TileSizeBytes;
            long maxDisk = options.MaxLocalDiskBytes;

            if (options.RemoteReadCacheBytes.HasValue)
            {
                long explicitCache = options.RemoteReadCacheBytes.Value;
                if (explicitCache == 0)
                {
                    return 0;
                }
                if (maxDisk > 0)
                {
                    if (maxDisk - explicitCache < minTileBytes)
                    {
                        throw new ArgumentOutOfRangeException(
                            nameof(options),
                            explicitCache,
                            $"RemoteReadCacheBytes ({explicitCache}) leaves less than minimum local spill tile space ({minTileBytes}) within MaxLocalDiskBytes ({maxDisk}).");
                    }
                    allocatorMaxDiskBytes = maxDisk - explicitCache;
                }
                return explicitCache;
            }

            long targetBase = options.LocalOffloadTargetBytes > 0
                ? options.LocalOffloadTargetBytes
                : SpillStoreOptions.DefaultLocalOffloadTargetBytes;
            long autoCache = Math.Min(targetBase / 4L, SpillStoreOptions.DefaultMaxAutoRemoteReadCacheBytes);

            if (maxDisk > 0)
            {
                long blobTarget = Math.Max(SpillLayout.TileSizeBytes, options.RemoteBlobTargetBytesForTests);
                if (maxDisk < 4L * blobTarget || maxDisk < 4L * minTileBytes)
                {
                    return 0;
                }
                autoCache = Math.Min(autoCache, maxDisk / 4L);
                if (maxDisk - autoCache < minTileBytes)
                {
                    return 0;
                }
                allocatorMaxDiskBytes = maxDisk - autoCache;
            }

            return autoCache;
        }

        public SpillStore(
            IMemoryAllocator allocator,
            SpillStoreOptions options,
            string? spillFilePath,
            Action<Exception>? onTerminalFailure = null,
            ILogger? logger = null,
            Meter? meter = null,
            string? streamName = null,
            IRawFileTransport? transportOverride = null,
            long maxProcessMemory = -1,
            Func<IReservoirStorageProvider, bool>? isDisallowedRemoteProvider = null)
        {
            _allocator = allocator ?? throw new ArgumentNullException(nameof(allocator));
            _options = options ?? throw new ArgumentNullException(nameof(options));
            _spillFilePath = spillFilePath;
            _onTerminalFailure = onTerminalFailure;
            _logger = logger;

            if (!options.DisableRemoteSpill && options.RemoteStorageProvider != null && options.RemoteStorageProviderFactory != null)
            {
                throw new ArgumentException("RemoteStorageProvider and RemoteStorageProviderFactory cannot both be configured simultaneously.", nameof(options));
            }
            if (options.RemoteReadCacheBytes.HasValue && options.RemoteReadCacheBytes.Value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(options), options.RemoteReadCacheBytes.Value, "RemoteReadCacheBytes must be non-negative.");
            }

            if (transportOverride != null)
            {
                _transport = transportOverride;
                _ownsFile = false;
            }
            else if (options.TransportFactoryForTests != null)
            {
                _transport = options.TransportFactoryForTests(spillFilePath ?? string.Empty);
                _ownsFile = false;
            }
            else
            {
                if (string.IsNullOrWhiteSpace(spillFilePath))
                {
                    throw new ArgumentException("Spill file path is required when no raw transport override is supplied.", nameof(spillFilePath));
                }
                _transport = RawFileTransportFactory.Create(spillFilePath, logger: _logger);
                _ownsFile = true;
            }

            try
            {
                long metaBudget = options.MetadataBytes > 0 ? options.MetadataBytes : -1;
                _metadataBudget = new SpillMetadataBudget(metaBudget);

                long chunkBudget = options.ResolveEffectiveBufferBytes(maxProcessMemory);
                long scratchBudget = options.ResolveEffectiveScratchBytes(maxProcessMemory);

                _chunkPool = new SpillBufferPool(_allocator, chunkBudget, _transport.Alignment, meter, streamName, poolName: "chunk");

                // When BufferBytes > 8 MiB, keep sealed chunks warm in RAM as a compressed write-back ring up to 75%
                // of BufferBytes (draining back to 50%), enabling zero-copy RAM reads and dead-chunk skips without
                // starving incoming bursts. Small/default budgets (<= 8 MiB) flush eagerly as chunks seal.
                if (chunkBudget > 8L * SpillLayout.ChunkSizeBytes)
                {
                    _flushHighWaterBytes = (chunkBudget * 3L) / 4L;
                    _flushLowWaterBytes = chunkBudget / 2L;
                }
                else
                {
                    _flushHighWaterBytes = 0;
                    _flushLowWaterBytes = 0;
                }
                _scratchPool = new SpillBufferPool(_allocator, scratchBudget, _transport.Alignment, meter, streamName, poolName: "scratch");
                _treeRegistry = new SpillTreeRegistry(_allocator, _metadataBudget);

                bool hasRemote = !options.DisableRemoteSpill && (options.RemoteStorageProvider != null || options.RemoteStorageProviderFactory != null);
                bool hasLocalDir = !string.IsNullOrEmpty(ResolveLocalSpillDirectory(options, _spillFilePath));
                long effectiveReadCacheBytes = ResolveEffectiveRemoteReadCacheBytes(options, hasRemote, hasLocalDir, out long allocatorMaxDiskBytes);

                _tileAllocator = new SpillTileAllocator(_allocator, _metadataBudget, allocatorMaxDiskBytes, SpillLayout.DefaultEmergencyReserveTiles);
                _scatterRegistry = new SpillScatterRegistry(_allocator, _metadataBudget);
                if (hasRemote)
                {
                    _remoteTier = new SpillRemoteTier(this, _allocator, _metadataBudget, options, _spillFilePath, _logger, meter, streamName, isDisallowedRemoteProvider, effectiveReadCacheBytes, _scratchPool);
                }
                _knownFileLength = _transport.Length;

                if (meter != null)
                {
                    _storeMetricsRegistration = s_storeMeterRegistrations.GetValue(meter, static m => new SharedStoreMetricsRegistration(m));
                    _storeMetricsNode = _storeMetricsRegistration.Register(this, streamName);
                }

                _flusherTask = _transport.SupportsOverlappedAsyncWrites
                    ? Task.Run(FlusherLoopAsync)
                    : Task.Factory.StartNew(
                        static state => ((SpillStore)state!).FlusherLoop(),
                        this,
                        CancellationToken.None,
                        TaskCreationOptions.LongRunning | TaskCreationOptions.DenyChildAttach,
                        TaskScheduler.Default);

                _remoteTier?.StartWorker();
            }
            catch
            {
                if (_storeMetricsRegistration != null && _storeMetricsNode != null)
                {
                    _storeMetricsRegistration.Unregister(_storeMetricsNode);
                }
                _remoteTier?.StopAndDrain();
                _remoteTier?.DisposeDirectory();
                _scatterRegistry?.Dispose();
                _tileAllocator?.Dispose();
                _treeRegistry?.Dispose();
                _scratchPool?.Dispose();
                _chunkPool?.Dispose();
                _transport.Dispose();
                _flusherSignal.Dispose();
                _shutdownCts.Dispose();
                if (_ownsFile && !string.IsNullOrEmpty(_spillFilePath))
                {
                    TryDeleteFileQuietly(_spillFilePath);
                }
                throw;
            }
        }

        internal SpillTileAllocator TileAllocator => _tileAllocator;
        internal SpillBufferPool ChunkPool => _chunkPool;
        internal SpillBufferPool ScratchPool => _scratchPool;
        internal SpillTreeRegistry TreeRegistry => _treeRegistry;
        internal SpillScatterRegistry ScatterRegistry => _scatterRegistry;
        internal SpillRemoteTier? RemoteTier => _remoteTier;
        internal bool HasActiveRemoteBlobs => _remoteTier != null && _remoteTier.Directory.ActiveBlobCount > 0;
        internal SpillMetadataBudget MetadataBudget => _metadataBudget;

        internal Task InitializeRemoteAsync(CancellationToken cancellationToken = default, bool throwOnProviderFailure = true)
            => _remoteTier != null ? _remoteTier.InitializeAsync(cancellationToken, throwOnProviderFailure) : Task.CompletedTask;
        internal long LocalInUseBytes => _tileAllocator.InUseTiles * SpillLayout.TileSizeBytes;
        internal long MaxLocalDiskBytes => _tileAllocator.MaxDiskBytes;
        internal bool IsRecovering => Volatile.Read(ref _recovering) != 0;
        internal bool HasLocalCapacityForEmergencyTiles(int tileCount)
        {
            long maxTiles = _tileAllocator.MaxDiskTiles;
            if (maxTiles <= 0)
            {
                return true;
            }
            long available = maxTiles - _tileAllocator.EmergencyReserveTiles - _tileAllocator.InUseTiles;
            return available >= tileCount;
        }
        internal IRawFileTransport Transport => Volatile.Read(ref _transport);
        internal Exception? TerminalFailure => Volatile.Read(ref _terminalFailure);
        internal long CollectedTilesTotal => Volatile.Read(ref _collectedTilesTotal);
        internal long FlushedChunksTotal => Volatile.Read(ref _flushedChunksTotal);
        internal long SkippedDeadChunksTotal => Volatile.Read(ref _skippedDeadChunksTotal);
        internal long ScatterFallbackRunsTotal => Volatile.Read(ref _scatterFallbackRunsTotal);

        public SpillTreeHandle CreateTreeHandle(SpillPlacementClass placementClass)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(SpillStore));
            }
            var (handleId, incarnation, table) = _treeRegistry.Register(placementClass);
            return new SpillTreeHandle(this, handleId, incarnation, table, placementClass);
        }

        internal void Write(
            SpillTreeHandle handle,
            long key,
            long version,
            SerializableObject value,
            SpillPlacementClass placementClass,
            bool declinable)
        {
            ThrowIfDisposedOrFaultedOrRecovering();
            int incarnation = handle.CurrentIncarnation;

            // 1. Serialize outside all SpillStore and SpillTable locks into a bounded native scratch buffer.
            var scratch = RentScratchWriter(allowOutOfBudget: !declinable, pageKey: key);
            try
            {
                value.Serialize(scratch);

                ReadOnlySpan<byte> payload = scratch.WrittenSpan;
                int payloadLen = payload.Length;
                var recordClass = SpillLayout.ClassifyRecord(payloadLen, _options.MaxRecordBytes, key);

                if (recordClass == SpillRecordClass.Packed)
                {
                    WritePacked(handle, incarnation, key, version, payload, placementClass, declinable);
                }
                else if (recordClass == SpillRecordClass.Run)
                {
                    WriteRun(handle, incarnation, key, version, payload, placementClass, declinable);
                }
                else
                {
                    WriteScatter(handle, incarnation, key, version, payload, placementClass, declinable);
                }
            }
            finally
            {
                ReturnScratchWriter(scratch);
            }
        }

        private SpillScratchWriter RentScratchWriter(bool allowOutOfBudget, long pageKey)
        {
            var slots = _scratchWriterSlots;
            int mask = slots.Length - 1;
            int start = Environment.CurrentManagedThreadId & mask;
            for (int i = 0; i < slots.Length; i++)
            {
                int idx = (start + i) & mask;
                if (Volatile.Read(ref slots[idx]) != null)
                {
                    var writer = Interlocked.Exchange(ref slots[idx], null);
                    if (writer != null)
                    {
                        writer.Reset(_options.MaxRecordBytes, allowOutOfBudget, pageKey);
                        return writer;
                    }
                }
            }
            return new SpillScratchWriter(_scratchPool, _options.MaxRecordBytes, allowOutOfBudget, pageKey);
        }

        private void ReturnScratchWriter(SpillScratchWriter writer)
        {
            writer.ReleaseBuffer();
            var slots = _scratchWriterSlots;
            int mask = slots.Length - 1;
            int start = Environment.CurrentManagedThreadId & mask;
            for (int i = 0; i < slots.Length; i++)
            {
                int idx = (start + i) & mask;
                if (Volatile.Read(ref slots[idx]) == null &&
                    Interlocked.CompareExchange(ref slots[idx], writer, null) == null)
                {
                    return;
                }
            }
            writer.Dispose();
        }

        private void WritePacked(
            SpillTreeHandle handle,
            int incarnation,
            long key,
            long version,
            ReadOnlySpan<byte> payload,
            SpillPlacementClass placementClass,
            bool declinable)
        {
            int payloadLen = payload.Length;
            int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
            long writeEpoch = Volatile.Read(ref _recoveryEpoch);

            SpillChunk chunk = ReservePackedSlot(placementClass, frameBytes, declinable, out int chunkOffset);
            bool installed = false;
            bool replaced = false;
            SpillTableEntry previous = default;
            SpillCapacityException? terminalCapacityEx = null;
            try
            {
                OnAfterPackedReserveForTests?.Invoke(chunk);

                // Copy header + payload into the reserved chunk slot with zero locks held (protected by writer pin).
                var dst = chunk.Buffer.Span.Slice(chunkOffset, frameBytes);
                var hdr = new SpillRecordHeader(
                    handle.HandleId,
                    incarnation,
                    key,
                    version,
                    payloadLen,
                    tileCount: 1,
                    SpillRecordHeader.PackFlags(SpillRecordClass.Packed, placementClass));
                hdr.WriteTo(dst);
                if (payloadLen > 0)
                {
                    payload.CopyTo(dst.Slice(SpillLayout.RecordHeaderSize));
                }

                // Publish into the tree's native table under table.SyncRoot.
                var entry = SpillTableEntry.Create(
                    key,
                    version,
                    SpillLocationKind.Chunk,
                    chunk.ChunkId,
                    (uint)chunkOffset,
                    (uint)payloadLen,
                    SpillRecordClass.Packed,
                    placementClass,
                    chunkGeneration: chunk.Generation);

                while (true)
                {
                    bool upserted;
                    lock (handle.Table.SyncRoot)
                    {
                        ValidateHandleForInstall_UnderTableLock(handle, incarnation, declinable, frameBytes);
                        ValidateChunkAndEpochForInstall_UnderTableLock(chunk, writeEpoch, declinable, frameBytes);
                        upserted = handle.Table.TryUpsert_Locked(in entry, out replaced, out previous);
                        if (upserted)
                        {
                            // Re-verify retirement/epoch/fault AFTER TryUpsert_Locked (which may have allocated
                            // a new table segment) while still holding Table.SyncRoot so no dangling entry can
                            // ever become visible to readers (F38 / F49).
                            if (Volatile.Read(ref _disposed) != 0 ||
                                Volatile.Read(ref _terminalFailure) != null ||
                                chunk.IsRetiredForDisposal ||
                                Volatile.Read(ref _recoveryEpoch) != writeEpoch ||
                                Volatile.Read(ref _recovering) != 0)
                            {
                                if (replaced)
                                {
                                    handle.Table.TryUpsert_Locked(in previous, out _, out _);
                                }
                                else
                                {
                                    handle.Table.TryRemove_Locked(key, checkVersion: true, expectedVersion: version, out _);
                                }
                                replaced = false;
                                previous = default;
                                ValidateChunkAndEpochForInstall_UnderTableLock(chunk, writeEpoch, declinable, frameBytes);
                            }
                            UpdateRegularSpillCountOnUpsert_UnderTableLock(handle, placementClass, replaced, in previous);
                            if (replaced && previous.LocationKind == SpillLocationKind.Chunk)
                            {
                                DecrementChunkLiveBytesById_UnderTableLock(previous.Location, previous.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)previous.Length));
                            }
                            installed = true;
                            break;
                        }
                    }

                    if (declinable)
                    {
                        throw new SpillAdmissionDeclinedException("MetadataBytes", SpillTable.EntrySizeBytes);
                    }
                    ThrowIfDisposedOrFaultedOrRecovering();
                    // TryUpsert_Locked returned false strictly because TransientBytes temporarily blocked admission;
                    // yield and retry until transient metadata clears (or genuine permanent SpillCapacityException throws) (F9 / F41).
                    Thread.Sleep(5);
                }
            }
            catch (SpillCapacityException capEx)
            {
                if (!installed)
                {
                    var dst = chunk.Buffer.Span.Slice(chunkOffset, frameBytes);
                    WriteTombstoneHeader(dst, payloadLen, placementClass);
                    DecrementChunkLiveBytes(chunk, frameBytes);
                }
                terminalCapacityEx = capEx;
                throw;
            }
            catch
            {
                if (!installed)
                {
                    // Ensure flusher never publishes an uninstalled slot (buffer stays pinned until ReleaseChunkWriter).
                    var dst = chunk.Buffer.Span.Slice(chunkOffset, frameBytes);
                    WriteTombstoneHeader(dst, payloadLen, placementClass);
                    DecrementChunkLiveBytes(chunk, frameBytes);
                }
                throw;
            }
            finally
            {
                ReleaseChunkWriter(chunk);
                if (terminalCapacityEx != null)
                {
                    TriggerTerminalFailure(terminalCapacityEx, writeEpoch);
                }
            }

            if (replaced && previous.LocationKind != SpillLocationKind.Chunk)
            {
                ReleaseStorageForEntry(in previous);
            }
        }

        private SpillChunk ReservePackedSlot(SpillPlacementClass placementClass, int frameBytes, bool declinable, out int chunkOffset)
        {
            int classIdx = (int)placementClass;
            SpillChunk? sealedToSignal = null;

            lock (_storeLock)
            {
                ThrowIfDisposedOrFaultedOrRecovering_Locked();
                var open = _openChunks[classIdx];
                if (open != null && open.TryReservePackedSlot_UnderStoreLock(frameBytes, out chunkOffset, out _))
                {
                    IncrementChunkLiveBytes(open, frameBytes);
                    return open;
                }

                // Current open chunk is full; seal it before opening a new one.
                if (open != null)
                {
                    SealOpenChunk_Locked(classIdx);
                    sealedToSignal = open;
                }
            }

            if (sealedToSignal != null)
            {
                if (Volatile.Read(ref sealedToSignal.LiveBytes) <= 0)
                {
                    SignalFlusher();
                }
                else
                {
                    MaybeSignalFlusher();
                }
            }

            // Rent a fresh 1 MiB chunk buffer outside _storeLock.
            while (true)
            {
                SpillPooledBuffer pooled = RentChunkBuffer(SpillLayout.ChunkSizeBytes, declinable);
                SpillChunk? newChunk = null;
                SpillChunk? reusedExisting = null;
                try
                {
                    lock (_storeLock)
                    {
                        ThrowIfDisposedOrFaultedOrRecovering_Locked();
                        // Another writer may have opened a fresh chunk while we rented ours.
                        var existing = _openChunks[classIdx];
                        if (existing != null && existing.TryReservePackedSlot_UnderStoreLock(frameBytes, out chunkOffset, out _))
                        {
                            IncrementChunkLiveBytes(existing, frameBytes);
                            pooled.Dispose();
                            pooled = default;
                            reusedExisting = existing;
                        }
                        else
                        {
                            if (existing != null)
                            {
                                SealOpenChunk_Locked(classIdx);
                                if (Volatile.Read(ref existing.LiveBytes) <= 0)
                                {
                                    SignalFlusher();
                                }
                                else
                                {
                                    MaybeSignalFlusher();
                                }
                            }

                            newChunk = RegisterChunk(pooled, placementClass, SpillRecordClass.Packed, SpillLayout.TilesPerChunk);
                            pooled = default;
                            _openChunks[classIdx] = newChunk;
                            bool reserved = newChunk.TryReservePackedSlot_UnderStoreLock(frameBytes, out chunkOffset, out _);
                            Debug.Assert(reserved, "Fresh 1 MiB Packed chunk must always fit any valid Packed record.");
                            IncrementChunkLiveBytes(newChunk, frameBytes);
                            return newChunk;
                        }
                    }
                    SignalChunkReturned();
                    return reusedExisting;
                }
                catch
                {
                    if (pooled.IsValid)
                    {
                        pooled.Dispose();
                        SignalChunkReturned();
                    }
                    if (newChunk != null)
                    {
                        RetireChunk(newChunk);
                    }
                    throw;
                }
            }
        }

        private void ReleaseChunkWriter(SpillChunk chunk)
        {
            int remaining = Interlocked.Decrement(ref chunk.ActiveWriters);
            Debug.Assert(remaining >= 0);
            bool wakeDead = remaining == 0 && chunk.State == SpillChunkState.Sealed && Volatile.Read(ref chunk.LiveBytes) <= 0;
            bool wakeLive = remaining == 0 && chunk.State == SpillChunkState.Sealed && !wakeDead;
            // Release writer pin AFTER decrementing ActiveWriters so native buffer remains valid through entire write.
            UnpinChunk(chunk, chunk.Generation);
            if (wakeDead)
            {
                SignalFlusher();
            }
            else if (wakeLive)
            {
                MaybeSignalFlusher();
            }
        }

        private void ValidateChunkAndEpochForInstall_UnderTableLock(SpillChunk chunk, long writeEpoch, bool declinable, int requestedBytes)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(SpillStore));
            }
            var err = Volatile.Read(ref _terminalFailure);
            if (err != null)
            {
                throw new IOException("SpillStore is in a terminal failure state.", err);
            }
            if (chunk.IsRetiredForDisposal || Volatile.Read(ref _recoveryEpoch) != writeEpoch || Volatile.Read(ref _recovering) != 0)
            {
                if (declinable)
                {
                    throw new SpillAdmissionDeclinedException("ChunkRetired", requestedBytes);
                }
                throw new InvalidOperationException("Spill chunk was retired concurrently during write.");
            }
        }

        private static void ValidateHandleForInstall_UnderTableLock(SpillTreeHandle handle, int expectedIncarnation, bool declinable, int requestedBytes)
        {
            if (handle.IsDisposed)
            {
                throw new ObjectDisposedException(nameof(SpillTreeHandle));
            }
            if (handle.IsResetting || handle.CurrentIncarnation != expectedIncarnation)
            {
                if (declinable)
                {
                    throw new SpillAdmissionDeclinedException("TreeReset", requestedBytes);
                }
                throw new InvalidOperationException($"Spill tree handle {handle.HandleId} was reset concurrently during write.");
            }
        }

        private static void UpdateRegularSpillCountOnUpsert_UnderTableLock(
            SpillTreeHandle handle,
            SpillPlacementClass newPlacementClass,
            bool replaced,
            in SpillTableEntry previous)
        {
            bool newIsRegular = newPlacementClass != SpillPlacementClass.StagingBuffer;
            bool oldIsRegular = replaced && previous.PlacementClass != SpillPlacementClass.StagingBuffer;
            if (newIsRegular && !oldIsRegular)
            {
                handle.OnRegularEntryAdded_UnderTableLock();
            }
            else if (!newIsRegular && oldIsRegular)
            {
                handle.OnRegularEntryRemoved_UnderTableLock();
            }
        }

        private static void WriteTombstoneHeader(Span<byte> frameSpan, int payloadLen, SpillPlacementClass placementClass)
        {
            new SpillRecordHeader(
                handleId: -1,
                incarnation: 0,
                pageId: 0,
                spillVersion: 0,
                payloadLength: payloadLen,
                tileCount: 1,
                SpillRecordHeader.PackFlags(SpillRecordClass.Packed, placementClass)).WriteTo(frameSpan);
        }

        private void WriteRun(
            SpillTreeHandle handle,
            int incarnation,
            long key,
            long version,
            ReadOnlySpan<byte> payload,
            SpillPlacementClass placementClass,
            bool declinable)
        {
            int payloadLen = payload.Length;
            int tileCount = SpillLayout.ComputeTileCount(payloadLen);
            int bufBytes = tileCount * SpillLayout.TileSizeBytes;

            long writeEpoch = Volatile.Read(ref _recoveryEpoch);
            SpillPooledBuffer pooled = RentChunkBuffer(bufBytes, declinable);
            SpillChunk? chunk = null;
            bool installed = false;
            bool enqueued = false;
            bool replaced = false;
            SpillTableEntry previous = default;
            SpillCapacityException? terminalCapacityEx = null;
            try
            {
                // Format tile 0 (RunStart + SpillRecordHeader) and tiles 1..k-1 (Continuation + SpillPartHeader).
                var span = pooled.Span;
                int remaining = payloadLen;
                int srcOffset = 0;
                for (int t = 0; t < tileCount; t++)
                {
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remaining);
                    var tileSpan = span.Slice(t * SpillLayout.TileSizeBytes, SpillLayout.TileSizeBytes);
                    var tileKind = t == 0 ? SpillTileKind.RunStart : SpillTileKind.Continuation;
                    int usedBytes = SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize + partLen;
                    new SpillTileHeader(tileKind, placementClass, 1, usedBytes).WriteTo(tileSpan);

                    if (t == 0)
                    {
                        new SpillRecordHeader(
                            handle.HandleId,
                            incarnation,
                            key,
                            version,
                            payloadLen,
                            (ushort)tileCount,
                            SpillRecordHeader.PackFlags(SpillRecordClass.Run, placementClass)).WriteTo(tileSpan.Slice(SpillLayout.TileHeaderSize));
                    }
                    else
                    {
                        new SpillPartHeader(
                            handle.HandleId,
                            incarnation,
                            key,
                            version,
                            partLen,
                            (ushort)t,
                            (ushort)tileCount).WriteTo(tileSpan.Slice(SpillLayout.TileHeaderSize));
                    }

                    payload.Slice(srcOffset, partLen).CopyTo(tileSpan.Slice(SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize, partLen));
                    if (usedBytes < SpillLayout.TileSizeBytes)
                    {
                        tileSpan.Slice(usedBytes).Clear();
                    }
                    srcOffset += partLen;
                    remaining -= partLen;
                }

                chunk = RegisterChunk(pooled, placementClass, SpillRecordClass.Run, tileCount);
                pooled = default; // Ownership transferred to chunk.
                chunk.UsedTileCount = tileCount;
                chunk.RunHandleId = handle.HandleId;
                chunk.RunIncarnation = incarnation;
                chunk.RunPageId = key;
                chunk.RunSpillVersion = version;
                chunk.RunPayloadLength = payloadLen;
                Interlocked.Add(ref chunk.LiveBytes, SpillLayout.ComputeRecordFrameBytes(payloadLen));
                Interlocked.Increment(ref chunk.LiveRecords);

                var entry = SpillTableEntry.Create(
                    key,
                    version,
                    SpillLocationKind.Chunk,
                    chunk.ChunkId,
                    offset: 0,
                    (uint)payloadLen,
                    SpillRecordClass.Run,
                    placementClass,
                    chunkGeneration: chunk.Generation);

                while (true)
                {
                    bool upserted;
                    lock (handle.Table.SyncRoot)
                    {
                        ValidateHandleForInstall_UnderTableLock(handle, incarnation, declinable, bufBytes);
                        ThrowIfDisposedOrFaultedOrRecovering();
                        if (Volatile.Read(ref _recoveryEpoch) != writeEpoch)
                        {
                            throw new InvalidOperationException("Spill store recovered concurrently during write.");
                        }
                        upserted = handle.Table.TryUpsert_Locked(in entry, out replaced, out previous);
                        if (upserted)
                        {
                            UpdateRegularSpillCountOnUpsert_UnderTableLock(handle, placementClass, replaced, in previous);
                            if (replaced && previous.LocationKind == SpillLocationKind.Chunk)
                            {
                                DecrementChunkLiveBytesById_UnderTableLock(previous.Location, previous.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)previous.Length));
                            }
                            installed = true;
                            break;
                        }
                    }

                    if (declinable)
                    {
                        throw new SpillAdmissionDeclinedException("MetadataBytes", SpillTable.EntrySizeBytes);
                    }
                    ThrowIfDisposedOrFaultedOrRecovering();
                    // TryUpsert_Locked returned false strictly because TransientBytes temporarily blocked admission;
                    // yield and retry until transient metadata clears (or genuine permanent SpillCapacityException throws) (F9 / F41).
                    Thread.Sleep(5);
                }

                // Seal and enqueue the dedicated Run chunk for background flush.
                lock (_storeLock)
                {
                    ThrowIfDisposedOrFaultedOrRecovering_Locked();
                    if (_recoveryEpoch != writeEpoch)
                    {
                        throw new InvalidOperationException("Spill store recovered concurrently during write.");
                    }
                    chunk.State = SpillChunkState.Sealed;
                    _flushQueue.Add(chunk);
                    enqueued = true;
                }
                if (Volatile.Read(ref chunk.LiveBytes) <= 0)
                {
                    SignalFlusher();
                }
                else
                {
                    MaybeSignalFlusher();
                }
            }
            catch (SpillCapacityException capEx)
            {
                terminalCapacityEx = capEx;
                CleanupUnenqueuedRunChunk(handle, key, version, ref pooled, chunk, installed, enqueued, replaced, in previous);
                throw;
            }
            catch
            {
                CleanupUnenqueuedRunChunk(handle, key, version, ref pooled, chunk, installed, enqueued, replaced, in previous);
                throw;
            }
            finally
            {
                if (terminalCapacityEx != null)
                {
                    TriggerTerminalFailure(terminalCapacityEx, writeEpoch);
                }
            }

            if (replaced && previous.LocationKind != SpillLocationKind.Chunk)
            {
                ReleaseStorageForEntry(in previous);
            }
        }

        private void CleanupUnenqueuedRunChunk(
            SpillTreeHandle handle,
            long key,
            long version,
            ref SpillPooledBuffer pooled,
            SpillChunk? chunk,
            bool installed,
            bool enqueued,
            bool replaced,
            in SpillTableEntry previous)
        {
            if (pooled.IsValid)
            {
                pooled.Dispose();
                pooled = default;
                SignalChunkReturned();
            }
            if (chunk != null && !enqueued)
            {
                if (installed)
                {
                    RemoveEntryIfMatchesChunk(handle, key, version, chunk.ChunkId, chunk.Generation);
                }
                RetireChunk(chunk);
            }
            if (installed && !enqueued && replaced && previous.LocationKind != SpillLocationKind.Chunk)
            {
                ReleaseStorageForEntry(in previous);
            }
        }

        private void WriteScatter(
            SpillTreeHandle handle,
            int incarnation,
            long key,
            long version,
            ReadOnlySpan<byte> payload,
            SpillPlacementClass placementClass,
            bool declinable)
        {
            int payloadLen = payload.Length;
            int tileCount = SpillLayout.ComputeTileCount(payloadLen);

            long writeEpoch = Volatile.Read(ref _recoveryEpoch);

            // Reserve physical tiles (run local collector if declined and non-declinable).
            SpillTileReservationOutcome outcome;
            try
            {
                outcome = ReserveTilesWithCollection(tileCount, declinable, useEmergencyReserve: false);
            }
            catch (SpillCapacityException capEx)
            {
                TriggerTerminalFailure(capEx, writeEpoch);
                throw;
            }
            if (outcome == SpillTileReservationOutcome.Declined)
            {
                if (declinable)
                {
                    throw new SpillAdmissionDeclinedException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes);
                }
                var capEx = new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes, key);
                TriggerTerminalFailure(capEx, writeEpoch);
                throw capEx;
            }
            if (outcome == SpillTileReservationOutcome.Impossible)
            {
                var ex = new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes, key);
                TriggerTerminalFailure(ex, writeEpoch);
                throw ex;
            }

            var tileIds = ArrayPool<uint>.Shared.Rent(tileCount);
            var tileGens = ArrayPool<uint>.Shared.Rent(tileCount);
            bool tilesAllocated = false;
            int publishedCount = 0;
            bool scatterCreated = false;
            uint scatterId = 0;
            uint scatterGen = 0;
            bool replaced = false;
            SpillTableEntry previous = default;
            Exception? terminalError = null;
            try
            {
                if (!_tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, tileIds.AsSpan(0, tileCount), tileGens.AsSpan(0, tileCount), requireContiguous: false, preferredPlacementClass: (int)placementClass))
                {
                    _tileAllocator.ReleaseReservedTiles(tileCount);
                    if (declinable)
                    {
                        throw new SpillAdmissionDeclinedException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes);
                    }
                    throw new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes, key);
                }
                tilesAllocated = true;

                while (true)
                {
                    if (_scatterRegistry.TryCreate(tileIds.AsSpan(0, tileCount), out scatterId, out scatterGen, key))
                    {
                        scatterCreated = true;
                        break;
                    }
                    if (declinable)
                    {
                        throw new SpillAdmissionDeclinedException("MetadataBytes", (long)tileCount * sizeof(uint));
                    }
                    ThrowIfDisposedOrFaultedOrRecovering();
                    Thread.Sleep(5);
                }

                uint maxTile = 0;
                for (int i = 0; i < tileCount; i++)
                {
                    if (tileIds[i] > maxTile) maxTile = tileIds[i];
                }

                // Write tiles directly in coalesced contiguous runs using a pooled aligned bounce buffer (up to 4 tiles = 1 MiB).
                int maxBatchTiles = Math.Min(tileCount, SpillLayout.TilesPerChunk);
                if (!_scratchPool.TryRent(maxBatchTiles * SpillLayout.TileSizeBytes, allowOutOfBudget: true, out var bounce))
                {
                    if (declinable)
                    {
                        throw new SpillAdmissionDeclinedException("ScratchBytes", (long)maxBatchTiles * SpillLayout.TileSizeBytes);
                    }
                    throw new ObjectDisposedException(nameof(SpillStore));
                }
                try
                {
                    EnsureFileLengthForTile(maxTile);

                    var transport = Volatile.Read(ref _transport);
                    int idx = 0;
                    while (idx < tileCount)
                    {
                        int runLen = 1;
                        while (idx + runLen < tileCount &&
                               runLen < maxBatchTiles &&
                               tileIds[idx + runLen] == tileIds[idx] + (uint)runLen)
                        {
                            runLen++;
                        }

                        var runSpan = bounce.Span.Slice(0, runLen * SpillLayout.TileSizeBytes);
                        for (int r = 0; r < runLen; r++)
                        {
                            int partIdx = idx + r;
                            int srcOffset = partIdx * SpillLayout.MaxPackedPayloadBytes;
                            int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, payloadLen - srcOffset);
                            int usedBytes = SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize + partLen;
                            var tileSpan = runSpan.Slice(r * SpillLayout.TileSizeBytes, SpillLayout.TileSizeBytes);
                            new SpillTileHeader(SpillTileKind.ScatterPart, placementClass, 1, usedBytes).WriteTo(tileSpan);
                            new SpillPartHeader(handle.HandleId, incarnation, key, version, partLen, (ushort)partIdx, (ushort)tileCount)
                                .WriteTo(tileSpan.Slice(SpillLayout.TileHeaderSize));
                            payload.Slice(srcOffset, partLen).CopyTo(tileSpan.Slice(SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize, partLen));
                            if (usedBytes < SpillLayout.TileSizeBytes)
                            {
                                tileSpan.Slice(usedBytes).Clear();
                            }
                        }

                        RawTransferHelper.WriteExact(transport, SpillLayout.TileOffset(tileIds[idx]), runSpan);
                        idx += runLen;
                    }
                }
                catch (Exception ex) when (ex is not SpillAdmissionDeclinedException && ex is not SpillCapacityException && ex is not ObjectDisposedException)
                {
                    terminalError = ex;
                    throw;
                }
                finally
                {
                    bounce.Dispose();
                }

                // Publish all scatter tiles as Live.
                for (int i = 0; i < tileCount; i++)
                {
                    int srcOffset = i * SpillLayout.MaxPackedPayloadBytes;
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, payloadLen - srcOffset);
                    int frameBytes = SpillLayout.ComputeRecordFrameBytes(partLen);
                    _tileAllocator.PublishTile(tileIds[i], SpillTileKind.ScatterPart, placementClass, frameBytes, tileGens[i], liveRecordCount: 1, isScatterHead: i == 0);
                    publishedCount++;
                }

                // Install in SpillTable.
                var entry = SpillTableEntry.Create(
                    key,
                    version,
                    SpillLocationKind.Scatter,
                    scatterId,
                    scatterGen,
                    (uint)payloadLen,
                    SpillRecordClass.Scatter,
                    placementClass);

                while (true)
                {
                    bool upserted;
                    lock (handle.Table.SyncRoot)
                    {
                        ValidateHandleForInstall_UnderTableLock(handle, incarnation, declinable, payloadLen);
                        ThrowIfDisposedOrFaultedOrRecovering();
                        if (Volatile.Read(ref _recoveryEpoch) != writeEpoch)
                        {
                            throw new InvalidOperationException("Spill store recovered concurrently during write.");
                        }
                        upserted = handle.Table.TryUpsert_Locked(in entry, out replaced, out previous);
                        if (upserted)
                        {
                            UpdateRegularSpillCountOnUpsert_UnderTableLock(handle, placementClass, replaced, in previous);
                            if (replaced && previous.LocationKind == SpillLocationKind.Chunk)
                            {
                                DecrementChunkLiveBytesById_UnderTableLock(previous.Location, previous.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)previous.Length));
                            }
                            break;
                        }
                    }

                    if (declinable)
                    {
                        throw new SpillAdmissionDeclinedException("MetadataBytes", SpillTable.EntrySizeBytes);
                    }
                    ThrowIfDisposedOrFaultedOrRecovering();
                    Thread.Sleep(5);
                }
                scatterCreated = false; // Ownership transferred to table entry.
            }
            catch (SpillCapacityException capEx)
            {
                terminalError = capEx;
                CleanupFailedScatter(tileIds, tileGens, tileCount, tilesAllocated, publishedCount, scatterCreated, scatterId, scatterGen);
                throw;
            }
            catch
            {
                CleanupFailedScatter(tileIds, tileGens, tileCount, tilesAllocated, publishedCount, scatterCreated, scatterId, scatterGen);
                throw;
            }
            finally
            {
                ArrayPool<uint>.Shared.Return(tileIds);
                ArrayPool<uint>.Shared.Return(tileGens);
                if (terminalError != null)
                {
                    TriggerTerminalFailure(terminalError, writeEpoch);
                }
            }

            if (replaced && previous.LocationKind != SpillLocationKind.Chunk)
            {
                ReleaseStorageForEntry(in previous);
            }
            _remoteTier?.OnLocalTilesChanged();
        }

        private void CleanupFailedScatter(
            uint[] tileIds,
            uint[] tileGens,
            int tileCount,
            bool tilesAllocated,
            int publishedCount,
            bool scatterCreated,
            uint scatterId,
            uint scatterGen)
        {
            if (scatterCreated)
            {
                if (publishedCount == tileCount)
                {
                    _scatterRegistry.Release(scatterId, scatterGen, tid => _tileAllocator.ReleaseExclusiveTile(tid));
                }
                else
                {
                    _scatterRegistry.Release(scatterId, scatterGen, onFreeTile: null);
                    if (tilesAllocated)
                    {
                        for (int i = 0; i < publishedCount; i++)
                        {
                            _tileAllocator.ReleaseExclusiveTile(tileIds[i], tileGens[i]);
                        }
                        for (int i = publishedCount; i < tileCount; i++)
                        {
                            _tileAllocator.AbortReservedTile(tileIds[i], tileGens[i]);
                        }
                    }
                }
            }
            else if (tilesAllocated)
            {
                for (int i = 0; i < publishedCount; i++)
                {
                    _tileAllocator.ReleaseExclusiveTile(tileIds[i], tileGens[i]);
                }
                for (int i = publishedCount; i < tileCount; i++)
                {
                    _tileAllocator.AbortReservedTile(tileIds[i], tileGens[i]);
                }
            }
        }

        private SpillPooledBuffer RentChunkBuffer(int bytes, bool declinable)
        {
            if (_chunkPool.TryRent(bytes, allowOutOfBudget: false, out var buf))
            {
                return buf;
            }

            if (declinable)
            {
                // Pressure release: force-drain sealed/open chunks and wake the flusher.
                SealAnyOpenChunksAndWakeFlusher(forceFlushAll: true);
                throw new SpillAdmissionDeclinedException("BufferBytes", bytes);
            }

            // Non-declinable path (e.g. B-epsilon WriteDirect outside storage locks): avoid sealing unrelated
            // placement classes' half-empty open chunks when the flusher already has queued/in-flight work.
            bool sealedOpenChunks = false;
            bool hasPendingWork;
            lock (_storeLock)
            {
                hasPendingWork = _flushQueue.Count > 0 || _flushingCount > 0;
            }
            if (hasPendingWork)
            {
                SignalFlusher();
            }
            else
            {
                SealAnyOpenChunksAndWakeFlusher(forceFlushAll: true);
                sealedOpenChunks = true;
            }

            OnBeforeRentChunkBufferWaitForTests?.Invoke();

            // Wait briefly for flusher to free a chunk using an epoch-guarded time-bounded Monitor.Wait.
            long waitTimeoutTicks = (Stopwatch.Frequency * RentChunkBufferWaitTimeoutMsForTests) / 1000L;
            long waitDeadlineTicks = Stopwatch.GetTimestamp() + Math.Max(1L, waitTimeoutTicks);
            int maxSliceMs = Math.Max(1, RentChunkBufferWaitSliceMsForTests);
            while (true)
            {
                ThrowIfDisposedOrFaulted();
                long observedEpoch = Volatile.Read(ref _chunkReturnEpoch);
                if (_chunkPool.TryRent(bytes, allowOutOfBudget: false, out buf))
                {
                    return buf;
                }
                OnBeforeRentChunkBufferFlusherBusyCheckForTests?.Invoke();
                bool flusherBusy;
                lock (_storeLock)
                {
                    flusherBusy = _flushQueue.Count > 0 || _flushingCount > 0;
                }
                if (!flusherBusy)
                {
                    if (Volatile.Read(ref _chunkReturnEpoch) != observedEpoch)
                    {
                        continue;
                    }
                    if (!sealedOpenChunks)
                    {
                        SealAnyOpenChunksAndWakeFlusher(forceFlushAll: true);
                        sealedOpenChunks = true;
                        continue;
                    }
                    // Flusher is idle with no queued chunks; avoid stalling on tiny configured BufferBytes.
                    break;
                }
                long remainingTicks = waitDeadlineTicks - Stopwatch.GetTimestamp();
                if (remainingTicks <= 0)
                {
                    break;
                }
                int sliceMs = (int)Math.Clamp((remainingTicks * 1000L) / Stopwatch.Frequency, 1L, maxSliceMs);
                OnBeforeRentChunkBufferLockForTests?.Invoke();
                bool enteredWait = false;
                bool signaled = false;
                lock (_chunkReturnLock)
                {
                    Interlocked.Increment(ref _chunkReturnWaiters);
                    try
                    {
                        if (Volatile.Read(ref _chunkReturnEpoch) == observedEpoch &&
                            Volatile.Read(ref _disposed) == 0 &&
                            Volatile.Read(ref _terminalFailure) == null)
                        {
                            OnRentChunkBufferWaitRegisteredForTests?.Invoke();
                            enteredWait = true;
                            signaled = Monitor.Wait(_chunkReturnLock, sliceMs);
                        }
                    }
                    finally
                    {
                        Interlocked.Decrement(ref _chunkReturnWaiters);
                    }
                }
                if (enteredWait)
                {
                    OnAfterRentChunkBufferWaitForTests?.Invoke(signaled);
                }
            }

            ThrowIfDisposedOrFaulted();
            if (_chunkPool.TryRent(bytes, allowOutOfBudget: true, out buf))
            {
                return buf;
            }
            throw new ObjectDisposedException(nameof(SpillStore));
        }

        private SpillChunk RegisterChunk(SpillPooledBuffer buffer, SpillPlacementClass placementClass, SpillRecordClass recordClass, int maxTiles)
        {
            lock (_chunkPinLock)
            {
                ThrowIfDisposedOrFaulted();
                uint id;
                uint gen;
                if (_freeChunkIds.Count > 0)
                {
                    id = _freeChunkIds.Pop();
                    gen = unchecked(_chunkSlots[id].Generation + 1) & SpillTableEntry.ChunkGenerationMask;
                    if (gen == 0) gen = 1;
                }
                else
                {
                    _freeChunkIds.EnsureCapacity(_chunkSlotCount + 1);
                    if (_chunkSlotCount == _chunkSlots.Length)
                    {
                        Array.Resize(ref _chunkSlots, _chunkSlots.Length == 0 ? 16 : _chunkSlots.Length * 2);
                    }
                    id = (uint)_chunkSlotCount++;
                    gen = 1;
                }

                var chunk = new SpillChunk(id, gen, buffer, placementClass, recordClass, maxTiles);
                _chunkSlots[id] = new ChunkSlot
                {
                    Chunk = chunk,
                    Generation = gen,
                    Active = true
                };
                if ((int)id >= _chunkSlotSnapshot.Length)
                {
                    var nextSnap = new SpillChunk?[_chunkSlots.Length];
                    Array.Copy(_chunkSlotSnapshot, nextSnap, _chunkSlotSnapshot.Length);
                    nextSnap[id] = chunk;
                    Volatile.Write(ref _chunkSlotSnapshot, nextSnap);
                }
                else
                {
                    Volatile.Write(ref _chunkSlotSnapshot[id], chunk);
                }
                return chunk;
            }
        }

        internal bool TryPinChunk(uint chunkId, [NotNullWhen(true)] out SpillChunkPin? pin)
            => TryPinChunk(chunkId, expectedGeneration: 0, out pin);

        internal bool TryPinChunk(uint chunkId, uint expectedGeneration, [NotNullWhen(true)] out SpillChunkPin? pin)
        {
            if (TryPinChunkRaw(chunkId, expectedGeneration, out var chunk, out uint gen))
            {
                pin = new SpillChunkPin(this, chunk, gen);
                return true;
            }
            pin = null;
            return false;
        }

        private bool TryPinChunkRaw(uint chunkId, uint expectedGeneration, [NotNullWhen(true)] out SpillChunk? chunk, out uint generation)
        {
            var snapshot = Volatile.Read(ref _chunkSlotSnapshot);
            if (chunkId >= (uint)snapshot.Length)
            {
                chunk = null;
                generation = 0;
                return false;
            }
            var candidate = Volatile.Read(ref snapshot[chunkId]);
            if (candidate == null ||
                (expectedGeneration != 0 && candidate.Generation != expectedGeneration) ||
                !candidate.HasBuffer ||
                !candidate.TryAcquirePin())
            {
                chunk = null;
                generation = 0;
                return false;
            }
            chunk = candidate;
            generation = candidate.Generation;
            return true;
        }

        internal void UnpinChunk(SpillChunk chunk, uint expectedGeneration)
        {
            if (chunk.Generation != expectedGeneration)
            {
                throw new InvalidOperationException($"Chunk {chunk.ChunkId} unpin generation mismatch.");
            }
            if (chunk.ReleasePin())
            {
                lock (_chunkPinLock)
                {
                    ReleaseChunkSlot_UnderPinLock(chunk);
                }
                chunk.DisposeBufferOnce();
                SignalChunkReturned();
            }
        }

        private void RetireChunk(SpillChunk chunk)
        {
            if (chunk.MarkRetired())
            {
                lock (_chunkPinLock)
                {
                    ReleaseChunkSlot_UnderPinLock(chunk);
                }
                chunk.DisposeBufferOnce();
                SignalChunkReturned();
            }
        }

        private void ReleaseChunkSlot_UnderPinLock(SpillChunk chunk)
        {
            Debug.Assert(Monitor.IsEntered(_chunkPinLock));
            uint id = chunk.ChunkId;
            if (id < (uint)_chunkSlotCount && ReferenceEquals(_chunkSlots[id].Chunk, chunk) && _chunkSlots[id].Active)
            {
                _chunkSlots[id].Active = false;
                _chunkSlots[id].Chunk = null;
                if (id < (uint)_chunkSlotSnapshot.Length && ReferenceEquals(_chunkSlotSnapshot[id], chunk))
                {
                    Volatile.Write(ref _chunkSlotSnapshot[id], null);
                }
                _freeChunkIds.Push(id);
            }
        }

        private void DecrementChunkLiveBytesById_UnderTableLock(uint chunkId, uint expectedGeneration, int frameBytes)
        {
            var snapshot = Volatile.Read(ref _chunkSlotSnapshot);
            if (chunkId < (uint)snapshot.Length)
            {
                var chunk = Volatile.Read(ref snapshot[chunkId]);
                if (chunk != null && (expectedGeneration == 0 || chunk.Generation == expectedGeneration))
                {
                    long remaining = Interlocked.Add(ref chunk.LiveBytes, -frameBytes);
                    Interlocked.Decrement(ref chunk.LiveRecords);
                    if (remaining <= 0 && chunk.State == SpillChunkState.Sealed)
                    {
                        SignalFlusher();
                    }
                }
            }
        }

        private static void IncrementChunkLiveBytes(SpillChunk chunk, int frameBytes)
        {
            Interlocked.Add(ref chunk.LiveBytes, frameBytes);
            Interlocked.Increment(ref chunk.LiveRecords);
        }

        private static void DecrementChunkLiveBytes(SpillChunk chunk, int frameBytes)
        {
            Interlocked.Add(ref chunk.LiveBytes, -frameBytes);
            Interlocked.Decrement(ref chunk.LiveRecords);
        }

        private bool SealOpenChunk_Locked(int classIdx)
        {
            Debug.Assert(Monitor.IsEntered(_storeLock));
            var chunk = _openChunks[classIdx];
            if (chunk == null)
            {
                return false;
            }
            _openChunks[classIdx] = null;
            chunk.State = SpillChunkState.Sealed;
            _flushQueue.Add(chunk);
            return true;
        }

        internal bool SealAnyOpenChunksAndWakeFlusher(bool forceFlushAll = false)
        {
            bool signal = false;
            bool flushesPending = false;
            lock (_storeLock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return false;
                }
                if (forceFlushAll)
                {
                    Volatile.Write(ref _forceFlushAll, 1);
                }
                for (int c = 0; c < PlacementClassCount; c++)
                {
                    if (SealOpenChunk_Locked(c))
                    {
                        signal = true;
                    }
                }
                if (_flushQueue.Count > 0)
                {
                    signal = true;
                }
                flushesPending = signal || _flushingCount > 0;
            }
            if (signal)
            {
                SignalFlusher();
            }
            return flushesPending;
        }

        internal void OnEvictionPassEnded()
        {
            // Only proactively seal open chunks under real chunk-pool pressure (>= 75% in use)
            // and avoid flushing nearly-empty chunks while the flusher already has work queued.
            if (_chunkPool.InUseBytes < (_chunkPool.BudgetBytes * 3) / 4)
            {
                return;
            }

            bool sealedAny = false;
            lock (_storeLock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return;
                }
                bool flusherIdle = _flushQueue.Count == 0 && _flushingCount == 0;
                for (int c = 0; c < PlacementClassCount; c++)
                {
                    var open = _openChunks[c];
                    if (open != null && (flusherIdle || open.ActiveTileIndex > 0 || open.ActiveTileUsedBytes >= SpillLayout.TileSizeBytes / 2))
                    {
                        SealOpenChunk_Locked(c);
                        sealedAny = true;
                    }
                }
            }
            if (sealedAny)
            {
                SignalFlusher();
            }
        }

        private enum ReadAttemptOutcome : byte
        {
            Missing = 0,
            Completed = 1,
            RemotePending = 2
        }

        internal ValueTask<OwnedSpillBytes> ReadOwnedAsync(SpillTreeHandle handle, long key, long expectedVersion, bool checkVersion)
        {
            ThrowIfDisposedOrFaulted();
            var outcome = TryReadRecordOwnedSync(handle, key, expectedVersion, checkVersion, removeAfterRead: false, out var owned);
            if (outcome == ReadAttemptOutcome.Completed)
            {
                return new ValueTask<OwnedSpillBytes>(owned);
            }
            if (outcome == ReadAttemptOutcome.RemotePending)
            {
                return ReadRemoteOwnedAsync(handle, key, expectedVersion, checkVersion, removeAfterRead: false);
            }
            throw new InvalidOperationException($"Spill entry not found for key '{key}' (handle={handle.HandleId}).");
        }

        internal bool TryRead<T>(
            SpillTreeHandle handle,
            long key,
            IStateSerializer<T> serializer,
            bool removeAfterRead,
            out ValueTask<T> readTask) where T : ICacheObject
        {
            ThrowIfDisposedOrFaulted();
            var outcome = TryReadAndDeserialize(handle, key, serializer, removeAfterRead, out var value);
            if (outcome == ReadAttemptOutcome.Completed)
            {
                readTask = ValueTask.FromResult(value!);
                return true;
            }
            if (outcome == ReadAttemptOutcome.Missing)
            {
                readTask = default;
                return false;
            }
            OnBeforeStartRemoteReadForTests?.Invoke();
            return TryStartRemoteRead(handle, key, serializer, removeAfterRead, out readTask);
        }

        internal ValueTask<T> Read<T>(
            SpillTreeHandle handle,
            long key,
            IStateSerializer<T> serializer,
            bool removeAfterRead) where T : ICacheObject
        {
            ThrowIfDisposedOrFaulted();
            var outcome = TryReadAndDeserialize<T, NoReadEpochGuard>(handle, key, serializer, removeAfterRead, out var value, default);
            if (outcome == ReadAttemptOutcome.Completed)
            {
                return ValueTask.FromResult(value!);
            }
            if (outcome == ReadAttemptOutcome.RemotePending)
            {
                return ReadRemoteAsync<T, NoReadEpochGuard>(handle, key, serializer, removeAfterRead, default, CancellationToken.None);
            }
            throw new InvalidOperationException($"Spill entry not found for key '{key}' (handle={handle.HandleId}).");
        }

        private interface ISpillReadEpochGuard
        {
            long ResolveReadEpoch(SpillStore store);
            void ValidateUnderTableLock(SpillStore store, SpillTreeHandle handle);
            bool CanRemoveUnderTableLock(SpillStore store, SpillTreeHandle handle);
        }

        private readonly struct NoReadEpochGuard : ISpillReadEpochGuard
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public long ResolveReadEpoch(SpillStore store) => Volatile.Read(ref store._recoveryEpoch);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void ValidateUnderTableLock(SpillStore store, SpillTreeHandle handle) { }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool CanRemoveUnderTableLock(SpillStore store, SpillTreeHandle handle) => true;
        }

        private readonly struct BatchReadEpochGuard : ISpillReadEpochGuard
        {
            private readonly long _expectedRecoveryEpoch;
            private readonly int _expectedHandleIncarnation;

            public BatchReadEpochGuard(long expectedRecoveryEpoch, int expectedHandleIncarnation)
            {
                _expectedRecoveryEpoch = expectedRecoveryEpoch;
                _expectedHandleIncarnation = expectedHandleIncarnation;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public long ResolveReadEpoch(SpillStore store) => _expectedRecoveryEpoch;

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void ValidateUnderTableLock(SpillStore store, SpillTreeHandle handle)
            {
                store.ThrowIfDisposedOrFaulted();
                if (handle.IsDisposed)
                {
                    throw new ObjectDisposedException(nameof(SpillTreeHandle));
                }
                if (Volatile.Read(ref store._recoveryEpoch) != _expectedRecoveryEpoch ||
                    handle.CurrentIncarnation != _expectedHandleIncarnation ||
                    Volatile.Read(ref store._recovering) != 0 ||
                    handle.IsResetting)
                {
                    throw new InvalidOperationException("Spill store recovered or tree was reset during batch read.");
                }
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public bool CanRemoveUnderTableLock(SpillStore store, SpillTreeHandle handle)
                => !handle.IsDisposed &&
                   Volatile.Read(ref store._recoveryEpoch) == _expectedRecoveryEpoch &&
                   handle.CurrentIncarnation == _expectedHandleIncarnation;
        }

        private ReadAttemptOutcome TryReadAndDeserialize<T>(
            SpillTreeHandle handle,
            long key,
            IStateSerializer<T> serializer,
            bool removeAfterRead,
            [MaybeNullWhen(false)] out T value) where T : ICacheObject
            => TryReadAndDeserialize<T, NoReadEpochGuard>(handle, key, serializer, removeAfterRead, out value, default);

        private ReadAttemptOutcome TryReadAndDeserialize<T, TEpochGuard>(
            SpillTreeHandle handle,
            long key,
            IStateSerializer<T> serializer,
            bool removeAfterRead,
            [MaybeNullWhen(false)] out T value,
            TEpochGuard epochGuard)
            where T : ICacheObject
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            for (int retry = 0; retry < MaxReadRetryLoops; retry++)
            {
                if (retry >= 4)
                {
                    Thread.Yield();
                }
                ThrowIfDisposedOrFaulted();
                long readEpoch = epochGuard.ResolveReadEpoch(this);

                SpillTableEntry entry;
                SpillChunk? pinnedChunk = null;
                uint pinnedChunkGen = 0;
                bool packedTilePinned = false;
                uint packedTileGen = 0;
                uint[]? runTileGens = null;
                int runTileCount = 0;
                SpillScatterPin? scatterPin = null;

                lock (handle.Table.SyncRoot)
                {
                    epochGuard.ValidateUnderTableLock(this, handle);

                    if (!handle.Table.TryGet_Locked(key, out entry))
                    {
                        value = default!;
                        return ReadAttemptOutcome.Missing;
                    }

                    if (entry.LocationKind == SpillLocationKind.Chunk)
                    {
                        if (!TryPinChunkRaw(entry.Location, entry.ChunkGeneration, out pinnedChunk, out pinnedChunkGen))
                        {
                            continue;
                        }
                    }
                    else if (entry.LocationKind == SpillLocationKind.LocalTile)
                    {
                        if (entry.RecordClass == SpillRecordClass.Packed)
                        {
                            if (!_tileAllocator.TryPinLiveTile(entry.Location, out packedTileGen))
                            {
                                continue;
                            }
                            packedTilePinned = true;
                        }
                        else if (entry.RecordClass == SpillRecordClass.Run)
                        {
                            runTileCount = SpillLayout.ComputeTileCount((int)entry.Length);
                            runTileGens = ArrayPool<uint>.Shared.Rent(runTileCount);
                            bool allPinned = true;
                            int pinnedCount = 0;
                            for (int t = 0; t < runTileCount; t++)
                            {
                                if (!_tileAllocator.TryPinLiveTile(entry.Location + (uint)t, out runTileGens[t]))
                                {
                                    allPinned = false;
                                    break;
                                }
                                pinnedCount++;
                            }
                            if (!allPinned)
                            {
                                for (int t = 0; t < pinnedCount; t++)
                                {
                                    _tileAllocator.UnpinTile(entry.Location + (uint)t, runTileGens[t]);
                                }
                                ArrayPool<uint>.Shared.Return(runTileGens);
                                runTileGens = null;
                                continue;
                            }
                        }
                        else
                        {
                            throw new InvalidOperationException($"Unexpected LocalTile record class {entry.RecordClass}.");
                        }
                    }
                    else if (entry.LocationKind == SpillLocationKind.Scatter)
                    {
                        if (!_scatterRegistry.TryPin(entry.Location, entry.Offset, out scatterPin))
                        {
                            continue;
                        }
                        if (_remoteTier != null && scatterPin.TileCount > 0)
                        {
                            _tileAllocator.TouchTileClock(scatterPin.Tiles[0]);
                        }
                    }
                    else if (_remoteTier != null && entry.LocationKind == SpillLocationKind.RemoteBlob)
                    {
                        value = default!;
                        return ReadAttemptOutcome.RemotePending;
                    }
                    else
                    {
                        throw new NotSupportedException($"Location kind {entry.LocationKind} is not supported in local spill store.");
                    }
                }

                // Read and deserialize outside all locks with zero PooledBytesOwner allocations and zero-copy chunk hits.
                T deserialized = default!;
                bool storageReadSucceeded = false;
                Exception? terminalReadError = null;
                try
                {
                    try
                    {
                        int payloadLen = (int)entry.Length;
                        if (pinnedChunk != null)
                        {
                            ValidateChunkHeader(pinnedChunk, handle.HandleId, key, in entry);
                            if (payloadLen == 0)
                            {
                                storageReadSucceeded = true;
                                deserialized = serializer.Deserialize(ReadOnlySequence<byte>.Empty, 0);
                            }
                            else if (entry.RecordClass == SpillRecordClass.Packed)
                            {
                                // True zero-copy: deserialize directly from the pinned in-memory chunk buffer.
                                int srcOffset = (int)entry.Offset + SpillLayout.RecordHeaderSize;
                                var payloadMem = pinnedChunk.Buffer.Memory.Slice(srcOffset, payloadLen);
                                storageReadSucceeded = true;
                                deserialized = serializer.Deserialize(new ReadOnlySequence<byte>(payloadMem), payloadLen);
                            }
                            else
                            {
                                // Run chunk: gather 2..4 tile slices into a single scratch buffer, unpin chunk, then deserialize.
                                // Set storageReadSucceeded only AFTER scratch rental and gather complete (F37).
                                if (!_scratchPool.TryRent(payloadLen, allowOutOfBudget: true, out var copyBuf))
                                {
                                    throw new InvalidOperationException($"Unable to allocate read copy buffer of {payloadLen} bytes.");
                                }
                                try
                                {
                                    GatherRunFromChunk(pinnedChunk.Buffer.Memory.Span, payloadLen, copyBuf.Span);
                                    var chunkToUnpin = pinnedChunk;
                                    pinnedChunk = null;
                                    UnpinChunk(chunkToUnpin, pinnedChunkGen);
                                    storageReadSucceeded = true;
                                    deserialized = serializer.Deserialize(new ReadOnlySequence<byte>(copyBuf.Memory.Slice(0, payloadLen)), payloadLen);
                                }
                                finally
                                {
                                    copyBuf.Dispose();
                                }
                            }
                        }
                        else if (packedTilePinned)
                        {
                            ReadPackedTileIntoScratch(handle.HandleId, key, in entry, out var readBuf, out int payloadOffset);
                            storageReadSucceeded = true;
                            try
                            {
                                // Clear pin flag BEFORE unpinning so outer finally never double-unpins if unpin throws.
                                packedTilePinned = false;
                                _tileAllocator.UnpinTile(entry.Location, packedTileGen);
                                if (payloadLen == 0)
                                {
                                    deserialized = serializer.Deserialize(ReadOnlySequence<byte>.Empty, 0);
                                }
                                else
                                {
                                    deserialized = serializer.Deserialize(new ReadOnlySequence<byte>(readBuf.Memory.Slice(payloadOffset, payloadLen)), payloadLen);
                                }
                            }
                            finally
                            {
                                readBuf.Dispose();
                            }
                        }
                        else if (scatterPin != null)
                        {
                            var destBuf = ReadScatterIntoScratch(scatterPin, handle.HandleId, key, in entry);
                            storageReadSucceeded = true;
                            try
                            {
                                var pinToDispose = scatterPin;
                                scatterPin = null;
                                pinToDispose.Dispose();
                                deserialized = serializer.Deserialize(new ReadOnlySequence<byte>(destBuf.Memory.Slice(0, payloadLen)), payloadLen);
                            }
                            finally
                            {
                                destBuf.Dispose();
                            }
                        }
                        else
                        {
                            var readBuf = ReadRunTilesIntoScratch(handle.HandleId, key, in entry, runTileCount);
                            storageReadSucceeded = true;
                            try
                            {
                                var gensToUnpin = runTileGens!;
                                runTileGens = null;
                                UnpinAndReturnRunTiles(entry.Location, gensToUnpin, runTileCount);
                                deserialized = serializer.Deserialize(new ReadOnlySequence<byte>(readBuf.Memory.Slice(0, payloadLen)), payloadLen);
                            }
                            finally
                            {
                                readBuf.Dispose();
                            }
                        }
                    }
                    catch (Exception ex) when (!storageReadSucceeded && ex is IOException or InvalidDataException or UnauthorizedAccessException)
                    {
                        terminalReadError = ex;
                        throw;
                    }
                    finally
                    {
                        if (pinnedChunk != null)
                        {
                            UnpinChunk(pinnedChunk, pinnedChunkGen);
                        }
                        else if (scatterPin != null)
                        {
                            scatterPin.Dispose();
                        }
                        else if (packedTilePinned)
                        {
                            _tileAllocator.UnpinTile(entry.Location, packedTileGen);
                        }
                        else if (runTileGens != null)
                        {
                            UnpinAndReturnRunTiles(entry.Location, runTileGens, runTileCount);
                        }
                    }
                }
                catch
                {
                    if (terminalReadError != null)
                    {
                        TriggerTerminalFailure(terminalReadError, readEpoch);
                    }
                    if (removeAfterRead && storageReadSucceeded)
                    {
                        RemoveEntryIfVersionMatches(handle, key, entry.SpillVersion, epochGuard);
                    }
                    throw;
                }

                if (removeAfterRead)
                {
                    RemoveEntryIfVersionMatches(handle, key, entry.SpillVersion, epochGuard);
                }

                value = deserialized;
                return ReadAttemptOutcome.Completed;
            }

            throw new InvalidOperationException($"Spill read exceeded {MaxReadRetryLoops} retries due to concurrent relocation for key {key}.");
        }

        private enum RemotePinLookupOutcome : byte
        {
            Missing = 0,
            MovedLocal = 1,
            Pinned = 2
        }

        private readonly struct RemoteReadPin
        {
            public readonly SpillTableEntry Entry;
            public readonly long ReadEpoch;
            public readonly int CapturedIncarnation;
            public readonly ulong FileId;
            public readonly int BlobTotalBytes;
            public readonly CancellationToken OpToken;

            public RemoteReadPin(SpillTableEntry entry, long readEpoch, int capturedIncarnation, ulong fileId, int blobTotalBytes, CancellationToken opToken)
            {
                Entry = entry;
                ReadEpoch = readEpoch;
                CapturedIncarnation = capturedIncarnation;
                FileId = fileId;
                BlobTotalBytes = blobTotalBytes;
                OpToken = opToken;
            }
        }

        private RemotePinLookupOutcome TryResolveAndPinRemote<TEpochGuard>(
            SpillRemoteTier remote,
            SpillTreeHandle handle,
            long key,
            bool checkVersion,
            long expectedVersion,
            TEpochGuard epochGuard,
            out RemoteReadPin pin)
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            for (int retry = 0; retry < MaxReadRetryLoops; retry++)
            {
                if (retry >= 4)
                {
                    Thread.Yield();
                }
                ThrowIfDisposedOrFaulted();

                InvalidDataException? staleSlotCorruption = null;
                long staleSlotEpoch = 0;
                lock (handle.Table.SyncRoot)
                {
                    epochGuard.ValidateUnderTableLock(this, handle);
                    ThrowIfDisposedOrFaulted();
                    if (handle.IsDisposed)
                    {
                        throw new ObjectDisposedException(nameof(SpillTreeHandle));
                    }
                    if (handle.IsResetting || Volatile.Read(ref _recovering) != 0)
                    {
                        throw new InvalidOperationException("Spill store recovered or tree was reset during read.");
                    }
                    if (!handle.Table.TryGet_Locked(key, out var entry))
                    {
                        pin = default;
                        return RemotePinLookupOutcome.Missing;
                    }
                    if (checkVersion && entry.SpillVersion != expectedVersion)
                    {
                        throw new InvalidOperationException(
                            $"Spill version mismatch for key '{key}': expected {expectedVersion}, stored {entry.SpillVersion}.");
                    }
                    if (entry.LocationKind != SpillLocationKind.RemoteBlob)
                    {
                        pin = default;
                        return RemotePinLookupOutcome.MovedLocal;
                    }

                    long readEpoch = epochGuard.ResolveReadEpoch(this);
                    int capturedIncarnation = handle.CurrentIncarnation;
                    OnBeforeRemotePinForTests?.Invoke();
                    var outcome = remote.TryPinAndEnterReadOp(entry.Location, entry.ChunkGeneration, out ulong fileId, out int blobTotalBytes, out CancellationToken opToken);
                    if (outcome == RemotePinAttemptOutcome.StaleSlot)
                    {
                        staleSlotEpoch = readEpoch;
                        staleSlotCorruption = new InvalidDataException(
                            $"Remote spill slot {entry.Location} (gen={entry.ChunkGeneration}) was not live while referenced by table entry for key '{key}'.");
                    }
                    else if (outcome == RemotePinAttemptOutcome.Disposed)
                    {
                        throw new ObjectDisposedException(nameof(SpillStore));
                    }
                    else if (outcome == RemotePinAttemptOutcome.Recovering)
                    {
                        throw new InvalidOperationException("Spill store is recovering.");
                    }
                    else
                    {
                        // Re-verify epoch and incarnation after op admission so a concurrent recovery cannot leave a stale readEpoch.
                        if (Volatile.Read(ref _recoveryEpoch) != readEpoch ||
                            Volatile.Read(ref _recovering) != 0 ||
                            handle.CurrentIncarnation != capturedIncarnation ||
                            handle.IsResetting)
                        {
                            remote.Unpin(entry.Location, entry.ChunkGeneration);
                            remote.ExitRemoteOp();
                            epochGuard.ValidateUnderTableLock(this, handle);
                            continue;
                        }

                        pin = new RemoteReadPin(entry, readEpoch, capturedIncarnation, fileId, blobTotalBytes, opToken);
                        return RemotePinLookupOutcome.Pinned;
                    }
                }

                if (staleSlotCorruption != null)
                {
                    TriggerTerminalFailure(staleSlotCorruption, staleSlotEpoch);
                    throw staleSlotCorruption;
                }
            }

            throw new InvalidOperationException($"Spill read exceeded {MaxReadRetryLoops} retries due to concurrent relocation for key {key}.");
        }

        private bool TryStartRemoteRead<T>(
            SpillTreeHandle handle,
            long key,
            IStateSerializer<T> serializer,
            bool removeAfterRead,
            out ValueTask<T> readTask) where T : ICacheObject
        {
            var remote = _remoteTier ?? throw new InvalidOperationException("Remote spill tier is not configured.");
            for (int retry = 0; retry < MaxReadRetryLoops; retry++)
            {
                if (retry >= 4)
                {
                    Thread.Yield();
                }

                var lookup = TryResolveAndPinRemote(remote, handle, key, checkVersion: false, expectedVersion: 0, new NoReadEpochGuard(), out var pin);
                if (lookup == RemotePinLookupOutcome.Missing)
                {
                    readTask = default;
                    return false;
                }
                if (lookup == RemotePinLookupOutcome.MovedLocal)
                {
                    var localOutcome = TryReadAndDeserialize(handle, key, serializer, removeAfterRead, out var localValue);
                    if (localOutcome == ReadAttemptOutcome.Completed)
                    {
                        readTask = ValueTask.FromResult(localValue!);
                        return true;
                    }
                    if (localOutcome == ReadAttemptOutcome.Missing)
                    {
                        readTask = default;
                        return false;
                    }
                    continue;
                }

                readTask = ReadRemotePinnedDeserializedAsync(remote, handle, key, pin, serializer, yieldFirst: true, removeAfterRead, new NoReadEpochGuard(), CancellationToken.None);
                return true;
            }

            throw new InvalidOperationException($"Spill read exceeded {MaxReadRetryLoops} retries due to concurrent relocation for key {key}.");
        }

        private async ValueTask<T> ReadRemoteAsync<T, TEpochGuard>(
            SpillTreeHandle handle,
            long key,
            IStateSerializer<T> serializer,
            bool removeAfterRead,
            TEpochGuard epochGuard,
            CancellationToken cancellationToken)
            where T : ICacheObject
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            var (found, value) = await TryReadRemoteAsync(handle, key, serializer, removeAfterRead, epochGuard, cancellationToken).ConfigureAwait(false);
            if (!found)
            {
                throw new InvalidOperationException($"Spill entry not found for key '{key}' (handle={handle.HandleId}).");
            }
            return value!;
        }

        private async ValueTask<(bool Found, T? Value)> TryReadRemoteAsync<T, TEpochGuard>(
            SpillTreeHandle handle,
            long key,
            IStateSerializer<T> serializer,
            bool removeAfterRead,
            TEpochGuard epochGuard,
            CancellationToken cancellationToken)
            where T : ICacheObject
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

            var remote = _remoteTier ?? throw new InvalidOperationException("Remote spill tier is not configured.");
            for (int retry = 0; retry < MaxReadRetryLoops; retry++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (retry >= 4)
                {
                    Thread.Yield();
                }

                var lookup = TryResolveAndPinRemote(remote, handle, key, checkVersion: false, expectedVersion: 0, epochGuard, out var pin);
                if (lookup == RemotePinLookupOutcome.Missing)
                {
                    return (false, default);
                }
                if (lookup == RemotePinLookupOutcome.MovedLocal)
                {
                    var localOutcome = TryReadAndDeserialize(handle, key, serializer, removeAfterRead, out var localValue, epochGuard);
                    if (localOutcome == ReadAttemptOutcome.Completed)
                    {
                        return (true, localValue);
                    }
                    if (localOutcome == ReadAttemptOutcome.Missing)
                    {
                        return (false, default);
                    }
                    continue;
                }

                var value = await ReadRemotePinnedDeserializedAsync(remote, handle, key, pin, serializer, yieldFirst: false, removeAfterRead, epochGuard, cancellationToken).ConfigureAwait(false);
                return (true, value);
            }

            throw new InvalidOperationException($"Spill read exceeded {MaxReadRetryLoops} retries due to concurrent relocation for key {key}.");
        }

        private async ValueTask<OwnedSpillBytes> ReadRemoteOwnedAsync(
            SpillTreeHandle handle,
            long key,
            long expectedVersion,
            bool checkVersion,
            bool removeAfterRead,
            CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

            var remote = _remoteTier ?? throw new InvalidOperationException("Remote spill tier is not configured.");
            for (int retry = 0; retry < MaxReadRetryLoops; retry++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (retry >= 4)
                {
                    Thread.Yield();
                }

                var lookup = TryResolveAndPinRemote(remote, handle, key, checkVersion, expectedVersion, new NoReadEpochGuard(), out var pin);
                if (lookup == RemotePinLookupOutcome.Missing)
                {
                    throw new InvalidOperationException($"Spill entry not found for key '{key}' (handle={handle.HandleId}).");
                }
                if (lookup == RemotePinLookupOutcome.MovedLocal)
                {
                    var localOutcome = TryReadRecordOwnedSync(handle, key, expectedVersion, checkVersion, removeAfterRead, out var localOwned);
                    if (localOutcome == ReadAttemptOutcome.Completed)
                    {
                        return localOwned;
                    }
                    if (localOutcome == ReadAttemptOutcome.Missing)
                    {
                        throw new InvalidOperationException($"Spill entry not found for key '{key}' (handle={handle.HandleId}).");
                    }
                    continue;
                }

                SpillPooledBuffer readBuf = default;
                bool ownsBuf = false;
                bool readSucceeded = false;
                bool exitedOp = false;
                try
                {
                    readBuf = await ReadPinnedRemoteFrameAsync(remote, handle, key, pin, yieldFirst: false, removeAfterRead, bypassReadCache: true, new NoReadEpochGuard(), cancellationToken).ConfigureAwait(false);
                    ownsBuf = true;
                    readSucceeded = true;
                    int payloadLen = (int)pin.Entry.Length;
                    if (payloadLen == 0)
                    {
                        return new OwnedSpillBytes(ReadOnlyMemory<byte>.Empty);
                    }
                    var owner = new PooledBytesOwner(readBuf);
                    ownsBuf = false;
                    return new OwnedSpillBytes(readBuf.Memory.Slice(SpillLayout.RecordHeaderSize, payloadLen), owner);
                }
                catch (Exception ex) when (!readSucceeded && IsTerminalStorageException(ex))
                {
                    // Exit active-op count before TriggerTerminalFailure so synchronous failure callbacks cannot self-deadlock.
                    exitedOp = true;
                    remote.ExitRemoteOp();
                    TriggerTerminalFailure(ex, pin.ReadEpoch);
                    throw;
                }
                finally
                {
                    if (ownsBuf)
                    {
                        readBuf.Dispose();
                    }
                    if (!exitedOp)
                    {
                        remote.ExitRemoteOp();
                    }
                }
            }

            throw new InvalidOperationException($"Spill read exceeded {MaxReadRetryLoops} retries due to concurrent relocation for key {key}.");
        }

        private async ValueTask<T> ReadRemotePinnedDeserializedAsync<T, TEpochGuard>(
            SpillRemoteTier remote,
            SpillTreeHandle handle,
            long key,
            RemoteReadPin pin,
            IStateSerializer<T> serializer,
            bool yieldFirst,
            bool removeAfterRead,
            TEpochGuard epochGuard,
            CancellationToken cancellationToken)
            where T : ICacheObject
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            SpillPooledBuffer readBuf = default;
            bool hasBuf = false;
            bool readSucceeded = false;
            bool exitedOp = false;
            try
            {
                readBuf = await ReadPinnedRemoteFrameAsync(remote, handle, key, pin, yieldFirst, removeAfterRead, bypassReadCache: removeAfterRead, epochGuard, cancellationToken).ConfigureAwait(false);
                hasBuf = true;
                readSucceeded = true;
                int payloadLen = (int)pin.Entry.Length;
                return payloadLen == 0
                    ? serializer.Deserialize(ReadOnlySequence<byte>.Empty, 0)
                    : serializer.Deserialize(new ReadOnlySequence<byte>(readBuf.Memory.Slice(SpillLayout.RecordHeaderSize, payloadLen)), payloadLen);
            }
            catch (Exception ex) when (!readSucceeded && IsTerminalStorageException(ex))
            {
                // Exit active-op count before TriggerTerminalFailure so synchronous failure callbacks cannot self-deadlock.
                exitedOp = true;
                remote.ExitRemoteOp();
                TriggerTerminalFailure(ex, pin.ReadEpoch);
                throw;
            }
            finally
            {
                if (hasBuf)
                {
                    readBuf.Dispose();
                }
                if (!exitedOp)
                {
                    remote.ExitRemoteOp();
                }
            }
        }

        private async ValueTask<SpillPooledBuffer> ReadPinnedRemoteFrameAsync<TEpochGuard>(
            SpillRemoteTier remote,
            SpillTreeHandle handle,
            long key,
            RemoteReadPin pin,
            bool yieldFirst,
            bool removeAfterRead,
            bool bypassReadCache,
            TEpochGuard epochGuard,
            CancellationToken cancellationToken)
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            bool pinned = true;
            SpillPooledBuffer readBuf = default;
            bool ownsBuf = false;

            try
            {
                if (yieldFirst)
                {
                    await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                }

                int payloadLen = (int)pin.Entry.Length;
                int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                if (!_scratchPool.TryRent(frameBytes, allowOutOfBudget: true, out readBuf))
                {
                    throw new InvalidOperationException($"Unable to allocate remote read buffer of {frameBytes} bytes.");
                }
                ownsBuf = true;

                using var linked = cancellationToken.CanBeCanceled
                    ? CancellationTokenSource.CreateLinkedTokenSource(pin.OpToken, cancellationToken)
                    : null;
                var ct = linked?.Token ?? pin.OpToken;
                ct.ThrowIfCancellationRequested();

                await remote.ReadRangeAsync(pin.FileId, pin.BlobTotalBytes, (long)pin.Entry.Offset, readBuf.Memory.Slice(0, frameBytes), ct, bypassReadCache: bypassReadCache).ConfigureAwait(false);
                ValidateRemoteRecordHeader(readBuf.Span, handle.HandleId, key, in pin.Entry, pin.FileId);

                // Unpin remote blob once frame bytes are verified in scratch memory.
                pinned = false;
                remote.Unpin(pin.Entry.Location, pin.Entry.ChunkGeneration);

                ValidateRemoteReadPostIoAndMaybeRemove(handle, key, in pin, removeAfterRead, epochGuard);

                ownsBuf = false;
                return readBuf;
            }
            finally
            {
                if (ownsBuf)
                {
                    readBuf.Dispose();
                }
                if (pinned)
                {
                    remote.Unpin(pin.Entry.Location, pin.Entry.ChunkGeneration);
                }
            }
        }

        private void ValidateRemoteReadPostIoAndMaybeRemove<TEpochGuard>(
            SpillTreeHandle handle,
            long key,
            in RemoteReadPin pin,
            bool removeAfterRead,
            TEpochGuard epochGuard)
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            SpillTableEntry removed = default;
            bool hadRemoved = false;

            lock (handle.Table.SyncRoot)
            {
                ThrowIfDisposedOrFaulted();
                if (handle.IsDisposed)
                {
                    throw new ObjectDisposedException(nameof(SpillTreeHandle));
                }
                if (Volatile.Read(ref _recoveryEpoch) != pin.ReadEpoch ||
                    handle.CurrentIncarnation != pin.CapturedIncarnation ||
                    Volatile.Read(ref _recovering) != 0 ||
                    handle.IsResetting)
                {
                    throw new InvalidOperationException("Spill store recovered or tree was reset during remote read.");
                }
                epochGuard.ValidateUnderTableLock(this, handle);

                if (removeAfterRead && epochGuard.CanRemoveUnderTableLock(this, handle))
                {
                    hadRemoved = handle.Table.TryRemove_Locked(key, checkVersion: true, expectedVersion: pin.Entry.SpillVersion, out removed);
                    if (hadRemoved)
                    {
                        if (removed.PlacementClass != SpillPlacementClass.StagingBuffer)
                        {
                            handle.OnRegularEntryRemoved_UnderTableLock();
                        }
                        if (removed.LocationKind == SpillLocationKind.Chunk)
                        {
                            DecrementChunkLiveBytesById_UnderTableLock(removed.Location, removed.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)removed.Length));
                        }
                    }
                }
            }

            if (hadRemoved && removed.LocationKind != SpillLocationKind.Chunk)
            {
                ReleaseStorageForEntry(in removed);
            }
        }

        private static void ValidateRemoteRecordHeader(ReadOnlySpan<byte> frameSpan, int handleId, long key, in SpillTableEntry entry, ulong fileId)
        {
            var hdr = SpillRecordHeader.ReadFrom(frameSpan.Slice(0, SpillLayout.RecordHeaderSize));
            if (hdr.HandleId != handleId || hdr.PageId != key || hdr.SpillVersion != entry.SpillVersion || hdr.PayloadLength != (int)entry.Length)
            {
                throw new InvalidDataException(
                    $"Corrupt remote spill record header in blob {fileId}+{entry.Offset}: expected (h={handleId}, k={key}, v={entry.SpillVersion}, len={entry.Length}), got (h={hdr.HandleId}, k={hdr.PageId}, v={hdr.SpillVersion}, len={hdr.PayloadLength}).");
            }
        }

        private void UnpinAndReturnRunTiles(uint firstTile, uint[] gens, int count)
        {
            Exception? firstEx = null;
            try
            {
                for (int t = 0; t < count; t++)
                {
                    try
                    {
                        _tileAllocator.UnpinTile(firstTile + (uint)t, gens[t]);
                    }
                    catch (Exception ex)
                    {
                        firstEx ??= ex;
                    }
                }
            }
            finally
            {
                ArrayPool<uint>.Shared.Return(gens);
            }
            if (firstEx != null)
            {
                throw firstEx;
            }
        }

        private static void ValidateChunkHeader(SpillChunk chunk, int handleId, long key, in SpillTableEntry entry)
        {
            if (entry.RecordClass == SpillRecordClass.Packed)
            {
                var hdr = SpillRecordHeader.ReadFrom(chunk.Buffer.Memory.Span.Slice((int)entry.Offset, SpillLayout.RecordHeaderSize));
                if (hdr.HandleId != handleId || hdr.PageId != key || hdr.SpillVersion != entry.SpillVersion || hdr.PayloadLength != (int)entry.Length)
                {
                    throw new InvalidDataException(
                        $"Corrupt Packed chunk record header in chunk {chunk.ChunkId}+{entry.Offset}: expected (h={handleId}, k={key}, v={entry.SpillVersion}, len={entry.Length}), got (h={hdr.HandleId}, k={hdr.PageId}, v={hdr.SpillVersion}, len={hdr.PayloadLength}).");
                }
            }
            else if (chunk.RunHandleId != handleId || chunk.RunPageId != key || chunk.RunSpillVersion != entry.SpillVersion || chunk.RunPayloadLength != (int)entry.Length)
            {
                throw new InvalidDataException(
                    $"Corrupt Run chunk metadata in chunk {chunk.ChunkId}: expected (h={handleId}, k={key}, v={entry.SpillVersion}, len={entry.Length}), got (h={chunk.RunHandleId}, k={chunk.RunPageId}, v={chunk.RunSpillVersion}, len={chunk.RunPayloadLength}).");
            }
        }

        private ReadAttemptOutcome TryReadRecordOwnedSync(
            SpillTreeHandle handle,
            long key,
            long expectedVersion,
            bool checkVersion,
            bool removeAfterRead,
            out OwnedSpillBytes result,
            bool throwOnVersionMismatch = true)
        {
            for (int retry = 0; retry < MaxReadRetryLoops; retry++)
            {
                if (retry >= 4)
                {
                    Thread.Yield();
                }
                ThrowIfDisposedOrFaulted();
                long readEpoch = Volatile.Read(ref _recoveryEpoch);

                SpillTableEntry entry;
                SpillChunk? pinnedChunk = null;
                uint pinnedChunkGen = 0;
                uint packedTileGen = 0;
                uint[]? runTileGens = null;
                int runTileCount = 0;
                SpillScatterPin? scatterPin = null;

                lock (handle.Table.SyncRoot)
                {
                    if (!handle.Table.TryGet_Locked(key, out entry))
                    {
                        result = default;
                        return ReadAttemptOutcome.Missing;
                    }
                    if (checkVersion && entry.SpillVersion != expectedVersion)
                    {
                        if (!throwOnVersionMismatch)
                        {
                            result = default;
                            return ReadAttemptOutcome.Missing;
                        }
                        throw new InvalidOperationException(
                            $"Spill version mismatch for key '{key}': expected {expectedVersion}, stored {entry.SpillVersion}.");
                    }

                    if (entry.LocationKind == SpillLocationKind.Chunk)
                    {
                        if (!TryPinChunkRaw(entry.Location, entry.ChunkGeneration, out pinnedChunk, out pinnedChunkGen))
                        {
                            continue;
                        }
                    }
                    else if (entry.LocationKind == SpillLocationKind.LocalTile)
                    {
                        if (entry.RecordClass == SpillRecordClass.Packed)
                        {
                            if (!_tileAllocator.TryPinLiveTile(entry.Location, out packedTileGen))
                            {
                                continue;
                            }
                        }
                        else if (entry.RecordClass == SpillRecordClass.Run)
                        {
                            runTileCount = SpillLayout.ComputeTileCount((int)entry.Length);
                            runTileGens = ArrayPool<uint>.Shared.Rent(runTileCount);
                            bool allPinned = true;
                            int pinnedCount = 0;
                            for (int t = 0; t < runTileCount; t++)
                            {
                                if (!_tileAllocator.TryPinLiveTile(entry.Location + (uint)t, out runTileGens[t]))
                                {
                                    allPinned = false;
                                    break;
                                }
                                pinnedCount++;
                            }
                            if (!allPinned)
                            {
                                for (int t = 0; t < pinnedCount; t++)
                                {
                                    _tileAllocator.UnpinTile(entry.Location + (uint)t, runTileGens[t]);
                                }
                                ArrayPool<uint>.Shared.Return(runTileGens);
                                runTileGens = null;
                                continue;
                            }
                        }
                        else
                        {
                            throw new InvalidOperationException($"Unexpected LocalTile record class {entry.RecordClass}.");
                        }
                    }
                    else if (entry.LocationKind == SpillLocationKind.Scatter)
                    {
                        if (!_scatterRegistry.TryPin(entry.Location, entry.Offset, out scatterPin))
                        {
                            continue;
                        }
                        if (_remoteTier != null && scatterPin.TileCount > 0)
                        {
                            _tileAllocator.TouchTileClock(scatterPin.Tiles[0]);
                        }
                    }
                    else if (_remoteTier != null && entry.LocationKind == SpillLocationKind.RemoteBlob)
                    {
                        result = default;
                        return ReadAttemptOutcome.RemotePending;
                    }
                    else
                    {
                        throw new NotSupportedException($"Location kind {entry.LocationKind} is not supported in local spill store.");
                    }
                }

                // Read outside all locks while holding the short pin.
                OwnedSpillBytes owned;
                Exception? terminalReadError = null;
                try
                {
                    try
                    {
                        if (pinnedChunk != null)
                        {
                            owned = ReadFromPinnedChunk(pinnedChunk, handle.HandleId, key, in entry);
                        }
                        else if (scatterPin != null)
                        {
                            owned = ReadFromPinnedScatter(scatterPin, handle.HandleId, key, in entry);
                        }
                        else if (entry.RecordClass == SpillRecordClass.Packed)
                        {
                            owned = ReadFromPinnedPackedTile(handle.HandleId, key, in entry);
                        }
                        else
                        {
                            owned = ReadFromPinnedRunTiles(handle.HandleId, key, in entry, runTileCount);
                        }
                    }
                    catch (Exception ex) when (ex is IOException or InvalidDataException or UnauthorizedAccessException)
                    {
                        terminalReadError = ex;
                        throw;
                    }
                    finally
                    {
                        if (pinnedChunk != null)
                        {
                            UnpinChunk(pinnedChunk, pinnedChunkGen);
                        }
                        else if (scatterPin != null)
                        {
                            scatterPin.Dispose();
                        }
                        else if (entry.RecordClass == SpillRecordClass.Packed)
                        {
                            _tileAllocator.UnpinTile(entry.Location, packedTileGen);
                        }
                        else if (runTileGens != null)
                        {
                            UnpinAndReturnRunTiles(entry.Location, runTileGens, runTileCount);
                        }
                    }
                }
                catch
                {
                    if (terminalReadError != null)
                    {
                        TriggerTerminalFailure(terminalReadError, readEpoch);
                    }
                    throw;
                }

                if (removeAfterRead)
                {
                    // Remove only if the exact version we read is still installed.
                    RemoveEntryIfVersionMatches(handle, key, entry.SpillVersion);
                }

                result = owned;
                return ReadAttemptOutcome.Completed;
            }

            throw new InvalidOperationException($"Spill read exceeded {MaxReadRetryLoops} retries due to concurrent relocation for key {key}.");
        }

        private static void GatherRunFromChunk(ReadOnlySpan<byte> chunkSpan, int payloadLen, Span<byte> destination)
        {
            int tileCount = SpillLayout.ComputeTileCount(payloadLen);
            int dstOffset = 0;
            int remaining = payloadLen;
            for (int t = 0; t < tileCount; t++)
            {
                int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remaining);
                int srcOffset = t * SpillLayout.TileSizeBytes + SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize;
                chunkSpan.Slice(srcOffset, partLen).CopyTo(destination.Slice(dstOffset, partLen));
                dstOffset += partLen;
                remaining -= partLen;
            }
        }

        private OwnedSpillBytes ReadFromPinnedChunk(SpillChunk chunk, int handleId, long key, in SpillTableEntry entry)
        {
            ValidateChunkHeader(chunk, handleId, key, in entry);
            int payloadLen = (int)entry.Length;
            if (payloadLen == 0)
            {
                return new OwnedSpillBytes(ReadOnlyMemory<byte>.Empty);
            }

            if (!_scratchPool.TryRent(payloadLen, allowOutOfBudget: true, out var copyBuf))
            {
                throw new InvalidOperationException($"Unable to allocate read copy buffer of {payloadLen} bytes.");
            }
            try
            {
                if (entry.RecordClass == SpillRecordClass.Packed)
                {
                    int srcOffset = (int)entry.Offset + SpillLayout.RecordHeaderSize;
                    chunk.Buffer.Memory.Span.Slice(srcOffset, payloadLen).CopyTo(copyBuf.Span);
                }
                else
                {
                    GatherRunFromChunk(chunk.Buffer.Memory.Span, payloadLen, copyBuf.Span);
                }
                return new OwnedSpillBytes(copyBuf.Memory.Slice(0, payloadLen), new PooledBytesOwner(copyBuf));
            }
            catch
            {
                copyBuf.Dispose();
                throw;
            }
        }

        private void ReadPackedTileIntoScratch(int handleId, long key, in SpillTableEntry entry, out SpillPooledBuffer readBuf, out int payloadOffset)
        {
            var transport = Volatile.Read(ref _transport);
            int payloadLen = (int)entry.Length;
            int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
            long tileBase = SpillLayout.TileOffset(entry.Location);
            long rawStart = tileBase + entry.Offset;

            int align = transport.RequiresAlignedTransfers ? transport.Alignment : 1;
            long readStart = align > 1 ? RawTransferHelper.AlignDown(rawStart, align) : rawStart;
            int headSkip = (int)(rawStart - readStart);
            int readLen = align > 1 ? RawTransferHelper.AlignUpInt(headSkip + frameBytes, align) : frameBytes;
            int maxInTile = (int)(tileBase + SpillLayout.TileSizeBytes - readStart);
            if (readLen > maxInTile)
            {
                readLen = maxInTile;
            }

            if (!_scratchPool.TryRent(readLen, allowOutOfBudget: true, out readBuf))
            {
                throw new InvalidOperationException($"Unable to allocate read buffer of {readLen} bytes.");
            }
            try
            {
                RawTransferHelper.ReadExact(transport, readStart, readBuf.Span.Slice(0, readLen));
                var hdr = SpillRecordHeader.ReadFrom(readBuf.Span.Slice(headSkip, SpillLayout.RecordHeaderSize));
                if (hdr.HandleId != handleId || hdr.PageId != key || hdr.SpillVersion != entry.SpillVersion || hdr.PayloadLength != payloadLen)
                {
                    throw new InvalidDataException(
                        $"Corrupt Packed spill record header at tile {entry.Location}+{entry.Offset}: expected (h={handleId}, k={key}, v={entry.SpillVersion}, len={payloadLen}), got (h={hdr.HandleId}, k={hdr.PageId}, v={hdr.SpillVersion}, len={hdr.PayloadLength}).");
                }
                payloadOffset = headSkip + SpillLayout.RecordHeaderSize;
            }
            catch
            {
                readBuf.Dispose();
                readBuf = default;
                throw;
            }
        }

        private OwnedSpillBytes ReadFromPinnedPackedTile(int handleId, long key, in SpillTableEntry entry)
        {
            int payloadLen = (int)entry.Length;
            ReadPackedTileIntoScratch(handleId, key, in entry, out var readBuf, out int payloadOffset);
            if (payloadLen == 0)
            {
                readBuf.Dispose();
                return new OwnedSpillBytes(ReadOnlyMemory<byte>.Empty);
            }
            try
            {
                return new OwnedSpillBytes(readBuf.Memory.Slice(payloadOffset, payloadLen), new PooledBytesOwner(readBuf));
            }
            catch
            {
                readBuf.Dispose();
                throw;
            }
        }

        private SpillPooledBuffer ReadRunTilesIntoScratch(int handleId, long key, in SpillTableEntry entry, int tileCount)
        {
            var transport = Volatile.Read(ref _transport);
            int payloadLen = (int)entry.Length;
            int totalBytes = tileCount * SpillLayout.TileSizeBytes;
            if (!_scratchPool.TryRent(totalBytes, allowOutOfBudget: true, out var readBuf))
            {
                throw new InvalidOperationException($"Unable to allocate Run read buffer of {totalBytes} bytes.");
            }
            try
            {
                var span = readBuf.Span.Slice(0, totalBytes);
                RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(entry.Location), span);

                int dstOffset = 0;
                int remaining = payloadLen;
                for (int t = 0; t < tileCount; t++)
                {
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remaining);
                    int tileOff = t * SpillLayout.TileSizeBytes;
                    if (t == 0)
                    {
                        var hdr = SpillRecordHeader.ReadFrom(span.Slice(tileOff + SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                        if (hdr.HandleId != handleId || hdr.PageId != key || hdr.SpillVersion != entry.SpillVersion || hdr.PayloadLength != payloadLen)
                        {
                            throw new InvalidDataException($"Corrupt Run header at tile {entry.Location} for key {key}.");
                        }
                    }
                    else
                    {
                        var phdr = SpillPartHeader.ReadFrom(span.Slice(tileOff + SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                        if (phdr.HandleId != handleId || phdr.PageId != key || phdr.SpillVersion != entry.SpillVersion || phdr.PartIndex != t || phdr.PartPayloadLength != partLen)
                        {
                            throw new InvalidDataException($"Corrupt Run continuation header at tile {entry.Location + (uint)t} for key {key}.");
                        }
                    }
                    int srcOff = tileOff + SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize;
                    span.Slice(srcOff, partLen).CopyTo(span.Slice(dstOffset, partLen));
                    dstOffset += partLen;
                    remaining -= partLen;
                }

                return readBuf;
            }
            catch
            {
                readBuf.Dispose();
                throw;
            }
        }

        private OwnedSpillBytes ReadFromPinnedRunTiles(int handleId, long key, in SpillTableEntry entry, int tileCount)
        {
            int payloadLen = (int)entry.Length;
            var readBuf = ReadRunTilesIntoScratch(handleId, key, in entry, tileCount);
            try
            {
                return new OwnedSpillBytes(readBuf.Memory.Slice(0, payloadLen), new PooledBytesOwner(readBuf));
            }
            catch
            {
                readBuf.Dispose();
                throw;
            }
        }

        private SpillPooledBuffer ReadScatterIntoScratch(SpillScatterPin pin, int handleId, long key, in SpillTableEntry entry)
        {
            var transport = Volatile.Read(ref _transport);
            int payloadLen = (int)entry.Length;
            int tileCount = pin.TileCount;
            if (!_scratchPool.TryRent(payloadLen, allowOutOfBudget: true, out var destBuf))
            {
                throw new InvalidOperationException($"Unable to allocate Scatter destination buffer of {payloadLen} bytes.");
            }
            // Establish destination cleanup immediately so an exception during bounce allocation never leaks destBuf.
            try
            {
                int bounceTiles = Math.Min(tileCount, SpillLayout.TilesPerChunk);
                if (!_scratchPool.TryRent(bounceTiles * SpillLayout.TileSizeBytes, allowOutOfBudget: true, out var bounceBuf))
                {
                    throw new InvalidOperationException("Unable to allocate Scatter read bounce buffer.");
                }

                try
                {
                    var destSpan = destBuf.Span.Slice(0, payloadLen);
                    int partIdx = 0;
                    var tiles = pin.Tiles;
                    while (partIdx < tileCount)
                    {
                        int runLen = 1;
                        while (partIdx + runLen < tileCount &&
                               runLen < bounceTiles &&
                               tiles[partIdx + runLen] == tiles[partIdx] + (uint)runLen)
                        {
                            runLen++;
                        }

                        var runSpan = bounceBuf.Span.Slice(0, runLen * SpillLayout.TileSizeBytes);
                        RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(tiles[partIdx]), runSpan);

                        for (int r = 0; r < runLen; r++)
                        {
                            int curPart = partIdx + r;
                            int dstOff = curPart * SpillLayout.MaxPackedPayloadBytes;
                            int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, payloadLen - dstOff);
                            var tileSpan = runSpan.Slice(r * SpillLayout.TileSizeBytes, SpillLayout.TileSizeBytes);
                            var phdr = SpillPartHeader.ReadFrom(tileSpan.Slice(SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                            if (phdr.HandleId != handleId || phdr.PageId != key || phdr.SpillVersion != entry.SpillVersion || phdr.PartIndex != curPart || phdr.PartPayloadLength != partLen)
                            {
                                throw new InvalidDataException($"Corrupt Scatter part header at tile {tiles[curPart]} for key {key}.");
                            }
                            tileSpan.Slice(SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize, partLen)
                                .CopyTo(destSpan.Slice(dstOff, partLen));
                        }

                        partIdx += runLen;
                    }
                }
                finally
                {
                    bounceBuf.Dispose();
                }

                return destBuf;
            }
            catch
            {
                destBuf.Dispose();
                throw;
            }
        }

        private OwnedSpillBytes ReadFromPinnedScatter(SpillScatterPin pin, int handleId, long key, in SpillTableEntry entry)
        {
            int payloadLen = (int)entry.Length;
            var destBuf = ReadScatterIntoScratch(pin, handleId, key, in entry);
            try
            {
                return new OwnedSpillBytes(destBuf.Memory.Slice(0, payloadLen), new PooledBytesOwner(destBuf));
            }
            catch
            {
                destBuf.Dispose();
                throw;
            }
        }

        internal void RemoveEntry(SpillTreeHandle handle, long key)
        {
            SpillTableEntry removed;
            bool hadEntry;
            lock (handle.Table.SyncRoot)
            {
                hadEntry = handle.Table.TryRemove_Locked(key, checkVersion: false, expectedVersion: 0, out removed);
                if (hadEntry)
                {
                    if (removed.PlacementClass != SpillPlacementClass.StagingBuffer)
                    {
                        handle.OnRegularEntryRemoved_UnderTableLock();
                    }
                    if (removed.LocationKind == SpillLocationKind.Chunk)
                    {
                        DecrementChunkLiveBytesById_UnderTableLock(removed.Location, removed.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)removed.Length));
                    }
                }
            }
            if (hadEntry && removed.LocationKind != SpillLocationKind.Chunk)
            {
                ReleaseStorageForEntry(in removed);
            }
        }

        internal void RemoveEntryIfVersionAtMost(SpillTreeHandle handle, long key, long maxVersion)
        {
            SpillTableEntry removed = default;
            bool hadEntry = false;
            lock (handle.Table.SyncRoot)
            {
                if (handle.Table.TryGet_Locked(key, out var existing) && existing.SpillVersion <= maxVersion)
                {
                    hadEntry = handle.Table.TryRemove_Locked(key, checkVersion: true, expectedVersion: existing.SpillVersion, out removed);
                    if (hadEntry)
                    {
                        if (removed.PlacementClass != SpillPlacementClass.StagingBuffer)
                        {
                            handle.OnRegularEntryRemoved_UnderTableLock();
                        }
                        if (removed.LocationKind == SpillLocationKind.Chunk)
                        {
                            DecrementChunkLiveBytesById_UnderTableLock(removed.Location, removed.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)removed.Length));
                        }
                    }
                }
            }
            if (hadEntry && removed.LocationKind != SpillLocationKind.Chunk)
            {
                ReleaseStorageForEntry(in removed);
            }
        }

        private void RemoveEntryIfMatchesChunk(
            SpillTreeHandle handle,
            long key,
            long expectedVersion,
            uint expectedChunkId,
            uint expectedChunkGeneration)
        {
            lock (handle.Table.SyncRoot)
            {
                if (handle.Table.TryGet_Locked(key, out var existing) &&
                    existing.SpillVersion == expectedVersion &&
                    existing.LocationKind == SpillLocationKind.Chunk &&
                    existing.Location == expectedChunkId &&
                    existing.ChunkGeneration == expectedChunkGeneration &&
                    handle.Table.TryRemove_Locked(key, checkVersion: true, expectedVersion: expectedVersion, out var removed))
                {
                    if (removed.PlacementClass != SpillPlacementClass.StagingBuffer)
                    {
                        handle.OnRegularEntryRemoved_UnderTableLock();
                    }
                    DecrementChunkLiveBytesById_UnderTableLock(removed.Location, removed.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)removed.Length));
                }
            }
        }

        private void RemoveEntryIfVersionMatches(SpillTreeHandle handle, long key, long expectedVersion)
            => RemoveEntryIfVersionMatches<NoReadEpochGuard>(handle, key, expectedVersion, default);

        private void RemoveEntryIfVersionMatches<TEpochGuard>(
            SpillTreeHandle handle,
            long key,
            long expectedVersion,
            TEpochGuard epochGuard)
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            SpillTableEntry removed = default;
            bool hadEntry = false;
            lock (handle.Table.SyncRoot)
            {
                if (!epochGuard.CanRemoveUnderTableLock(this, handle))
                {
                    return;
                }
                hadEntry = handle.Table.TryRemove_Locked(key, checkVersion: true, expectedVersion: expectedVersion, out removed);
                if (hadEntry)
                {
                    if (removed.PlacementClass != SpillPlacementClass.StagingBuffer)
                    {
                        handle.OnRegularEntryRemoved_UnderTableLock();
                    }
                    if (removed.LocationKind == SpillLocationKind.Chunk)
                    {
                        DecrementChunkLiveBytesById_UnderTableLock(removed.Location, removed.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)removed.Length));
                    }
                }
            }
            if (hadEntry && removed.LocationKind != SpillLocationKind.Chunk)
            {
                ReleaseStorageForEntry(in removed);
            }
        }

        internal void ReleaseStorageForEntry(in SpillTableEntry entry)
        {
            if (entry.LocationKind == SpillLocationKind.Chunk)
            {
                DecrementChunkLiveBytesById_UnderTableLock(entry.Location, entry.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)entry.Length));
            }
            else if (entry.LocationKind == SpillLocationKind.LocalTile)
            {
                if (entry.RecordClass == SpillRecordClass.Packed)
                {
                    _tileAllocator.ReleaseLiveBytes(entry.Location, SpillLayout.ComputeRecordFrameBytes((int)entry.Length), releasedRecordCount: 1);
                }
                else if (entry.RecordClass == SpillRecordClass.Run)
                {
                    int tileCount = SpillLayout.ComputeTileCount((int)entry.Length);
                    for (int t = 0; t < tileCount; t++)
                    {
                        _tileAllocator.ReleaseExclusiveTile(entry.Location + (uint)t);
                    }
                }
            }
            else if (entry.LocationKind == SpillLocationKind.Scatter)
            {
                _scatterRegistry.Release(entry.Location, entry.Offset, tid => _tileAllocator.ReleaseExclusiveTile(tid));
            }
            else if (_remoteTier != null && entry.LocationKind == SpillLocationKind.RemoteBlob)
            {
                _remoteTier.ReleaseRecord(entry.Location, entry.ChunkGeneration, SpillLayout.ComputeRecordFrameBytes((int)entry.Length));
            }
        }

        internal int ResetTree(SpillTreeHandle handle)
        {
            return _treeRegistry.Reset(handle.HandleId, handle.RegistrationEpoch, e => ReleaseStorageForEntry(in e));
        }

        internal void RetireTree(SpillTreeHandle handle)
        {
            _treeRegistry.Retire(handle.HandleId, handle.RegistrationEpoch, e => ReleaseStorageForEntry(in e));
        }

        internal void EnsureFileLengthForTile(uint maxTileIndex)
        {
            long requiredBytes = checked(((long)maxTileIndex + 1L) * SpillLayout.TileSizeBytes);
            if (Volatile.Read(ref _knownFileLength) >= requiredBytes)
            {
                return;
            }
            lock (_fileLengthLock)
            {
                long current = _knownFileLength;
                if (current >= requiredBytes)
                {
                    return;
                }

                // Grow in smooth increments (up to 16 MiB steps) to avoid per-chunk OS SetLength metadata overhead.
                // On Windows NTFS, SetLength extends EOF without advancing valid-data length; steady-state tile reuse stays overlapped.
                const long MaxGrowthStepBytes = 16L * 1024 * 1024;
                long targetBytes;
                if (requiredBytes <= SpillLayout.ChunkSizeBytes)
                {
                    targetBytes = requiredBytes;
                }
                else
                {
                    long step = current >= MaxGrowthStepBytes
                        ? MaxGrowthStepBytes
                        : Math.Max(SpillLayout.ChunkSizeBytes, current);
                    long stepped = ((requiredBytes + step - 1) / step) * step;
                    targetBytes = Math.Max(requiredBytes, stepped);
                }

                long maxDiskTiles = _tileAllocator.MaxDiskTiles;
                long maxDiskAligned = maxDiskTiles > 0 ? maxDiskTiles * SpillLayout.TileSizeBytes : -1;
                if (maxDiskAligned > 0 && targetBytes > maxDiskAligned)
                {
                    targetBytes = Math.Max(requiredBytes, maxDiskAligned);
                }

                Volatile.Read(ref _transport).SetLength(targetBytes);
                Volatile.Write(ref _knownFileLength, targetBytes);
            }
        }

        internal void TriggerTerminalFailure(Exception error, long expectedEpoch = -1, bool dispatchCallbackAsync = false)
        {
            bool won = false;
            long wonEpoch = -1;
            var callback = _onTerminalFailure;
            bool dispatchAsync = dispatchCallbackAsync && callback != null;
            lock (_storeLock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return;
                }
                if (expectedEpoch >= 0 && _recoveryEpoch != expectedEpoch)
                {
                    return;
                }
                if (Volatile.Read(ref _terminalFailure) == null)
                {
                    Volatile.Write(ref _terminalFailure, error);
                    wonEpoch = _recoveryEpoch;
                    won = true;
                }
            }

            if (won)
            {
                try
                {
                    _logger?.LogError(error, "SpillStore entered terminal failure state.");
                }
                catch
                {
                    // Never allow a failing log provider to abort waiter wakeups or callback dispatch.
                }
                // Wake blocked waiters with the exact captured error BEFORE notifying StateManagerSync.FailStorage.
                SignalChunkReturned();
                NotifyFlushIdleWaiters(error);
                if (callback != null)
                {
                    if (dispatchAsync)
                    {
                        bool registered = false;
                        lock (_storeLock)
                        {
                            if (Volatile.Read(ref _disposed) == 0 &&
                                _recoveryEpoch == wonEpoch &&
                                ReferenceEquals(Volatile.Read(ref _terminalFailure), error))
                            {
                                _pendingAsyncFailureCallbacks++;
                                registered = true;
                            }
                        }

                        if (!registered)
                        {
                            return;
                        }

                        // Dispatch worker-originated failure notifications off the worker thread, fenced by epoch and disposal.
                        try
                        {
                            ThreadPool.UnsafeQueueUserWorkItem(static state =>
                            {
                                var prev = t_inAsyncFailureCallbackStore;
                                t_inAsyncFailureCallbackStore = state.Store;
                                try
                                {
                                    state.Store.OnBeforeAsyncFailureCallbackFenceForTests?.Invoke();
                                    bool shouldInvoke;
                                    lock (state.Store._storeLock)
                                    {
                                        shouldInvoke = Volatile.Read(ref state.Store._disposed) == 0 &&
                                            state.Store._recoveryEpoch == state.Epoch &&
                                            ReferenceEquals(Volatile.Read(ref state.Store._terminalFailure), state.Error);
                                    }
                                    if (shouldInvoke)
                                    {
                                        state.Callback(state.Error);
                                    }
                                }
                                catch
                                {
                                    // Never allow callback failure to mask storage error.
                                }
                                finally
                                {
                                    t_inAsyncFailureCallbackStore = prev;
                                    lock (state.Store._storeLock)
                                    {
                                        state.Store._pendingAsyncFailureCallbacks--;
                                        if (state.Store._pendingAsyncFailureCallbacks == 0)
                                        {
                                            Monitor.PulseAll(state.Store._storeLock);
                                        }
                                    }
                                }
                            }, (Store: this, Callback: callback, Error: error, Epoch: wonEpoch), preferLocal: false);
                        }
                        catch
                        {
                            lock (_storeLock)
                            {
                                _pendingAsyncFailureCallbacks--;
                                if (_pendingAsyncFailureCallbacks == 0)
                                {
                                    Monitor.PulseAll(_storeLock);
                                }
                            }
                        }
                    }
                    else
                    {
                        try
                        {
                            callback(error);
                        }
                        catch
                        {
                            // Never allow callback failure to mask storage error.
                        }
                    }
                }
            }
        }

        /// <summary>
        /// Clears a prior terminal failure epoch during stream recovery once all state clients have reset their trees.
        /// Drains all in-flight flushes and collector work, advances the recovery epoch, reopens a fresh spill file
        /// for owned transports, retires stale chunks, and reopens admission.
        /// </summary>
        internal void ResetAfterRecovery()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }
            if (!_ownsFile && Volatile.Read(ref _transport).IsRetired)
            {
                return;
            }

            lock (_recoveryLock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return;
                }
                if (!_ownsFile && Volatile.Read(ref _transport).IsRetired)
                {
                    return;
                }

                List<SpillChunk>? staleChunks = null;
                CancellationTokenSource? oldRemoteEpochCts = null;
                lock (_storeLock)
                {
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        return;
                    }
                    Volatile.Write(ref _recovering, 1);
                    Interlocked.Increment(ref _recoveryEpoch);
                    oldRemoteEpochCts = _remoteTier?.BeginRecoveryEpoch_UnderStoreLock();
                    for (int c = 0; c < PlacementClassCount; c++)
                    {
                        if (_openChunks[c] != null)
                        {
                            (staleChunks ??= new List<SpillChunk>()).Add(_openChunks[c]!);
                            _openChunks[c] = null;
                        }
                    }
                    if (_flushQueue.Count > 0)
                    {
                        (staleChunks ??= new List<SpillChunk>()).AddRange(_flushQueue);
                        _flushQueue.Clear();
                    }
                }

                // Cancel old-epoch remote operations strictly outside _storeLock.
                if (oldRemoteEpochCts != null)
                {
                    try
                    {
                        oldRemoteEpochCts.Cancel();
                    }
                    catch
                    {
                        // Cancellation callback errors must not abort recovery.
                    }
                }

                bool restartSucceeded = false;
                Exception? restartFailure = null;
                try
                {
                    if (staleChunks != null)
                    {
                        for (int i = 0; i < staleChunks.Count; i++)
                        {
                            RetireChunk(staleChunks[i]);
                        }
                    }

                    // Wait for any in-flight old-epoch flushes and detached batch-read drains before reopening.
                    OnBeforeRecoveryDrainForTests?.Invoke();
                    lock (_storeLock)
                    {
                        bool signaledRecoveryWait = false;
                        while (_flushingCount > 0 && Volatile.Read(ref _disposed) == 0)
                        {
                            if (!signaledRecoveryWait)
                            {
                                signaledRecoveryWait = true;
                                OnAfterRecoveryEnterWaitForFlushesForTests?.Invoke();
                            }
                            Monitor.Wait(_storeLock, 50);
                        }
                    }
                    WaitForDetachedBatchDrains();
                    _remoteTier?.WaitForOldEpochOperations();
                    oldRemoteEpochCts?.Dispose();
                    oldRemoteEpochCts = null;

                    // Serialize with collector and file truncation; reopen a fresh local file for owned transports when empty.
                    lock (_collectorLock)
                    {
                        lock (_fileLengthLock)
                        {
                            if (Volatile.Read(ref _disposed) != 0)
                            {
                                return;
                            }

                            // Drop _knownFileLength with full fence BEFORE truncating extents so no fast-path growth races (F39).
                            Interlocked.Exchange(ref _knownFileLength, 0);
                            OnAfterRecoveryEnteredCriticalSectionForTests?.Invoke();

                            if (_ownsFile && !string.IsNullOrEmpty(_spillFilePath) && _tileAllocator.InUseTiles == 0)
                            {
                                _tileAllocator.TryTruncateTrailingFreeExtents(int.MaxValue, out _);
                                var oldTransport = Volatile.Read(ref _transport);
                                string oldPath = _spillFilePath;
                                string dir = Path.GetDirectoryName(oldPath) ?? ".";
                                string freshPath = Path.Combine(dir, $"spill_rec_{Guid.NewGuid():N}.bin");

                                // Fail recovery and preserve terminal failure if fresh transport creation fails (F32).
                                var freshTransport = RawFileTransportFactory.Create(freshPath, logger: _logger);
                                if (Volatile.Read(ref _disposed) != 0)
                                {
                                    freshTransport.BeginRetire();
                                    freshTransport.Dispose();
                                    TryDeleteFileQuietly(freshPath);
                                    return;
                                }

                                // Update _knownFileLength BEFORE publishing the new 0-byte transport (F39).
                                Volatile.Write(ref _knownFileLength, freshTransport.Length);
                                Volatile.Write(ref _transport, freshTransport);
                                _spillFilePath = freshPath;
                                oldTransport.BeginRetire();
                                oldTransport.Dispose();
                                TryDeleteFileQuietly(oldPath);
                            }
                            else
                            {
                                Volatile.Write(ref _knownFileLength, Volatile.Read(ref _transport).Length);
                            }
                        }
                    }

                    if (_flusherTask.IsCompleted && Volatile.Read(ref _disposed) == 0)
                    {
                        throw new InvalidOperationException("SpillStore background flusher task terminated unexpectedly.");
                    }

                    restartSucceeded = true;
                }
                catch (Exception ex)
                {
                    restartFailure = ex;
                    throw;
                }
                finally
                {
                    if (oldRemoteEpochCts != null)
                    {
                        _remoteTier?.WaitForOldEpochOperations();
                        oldRemoteEpochCts.Dispose();
                    }
                    lock (_storeLock)
                    {
                        if (Volatile.Read(ref _disposed) == 0)
                        {
                            if (restartSucceeded)
                            {
                                Volatile.Write(ref _terminalFailure, null);
                                _remoteTier?.EndRecoveryEpoch_UnderStoreLock();
                            }
                            else
                            {
                                if (restartFailure != null && Volatile.Read(ref _terminalFailure) == null)
                                {
                                    Volatile.Write(ref _terminalFailure, restartFailure);
                                }
                                // Old-epoch ops have already drained above; reopen admission so subsequent recovery retries can re-initialize.
                                _remoteTier?.ReopenAdmissionAfterFailedRecovery_UnderStoreLock();
                            }
                        }
                        Volatile.Write(ref _recovering, 0);
                        Monitor.PulseAll(_storeLock);
                    }
                    OnAfterRecoveryReleasedStoreLockForTests?.Invoke();
                    if (restartSucceeded && Volatile.Read(ref _disposed) == 0)
                    {
                        SignalFlusher();
                        _remoteTier?.WakeWorkerAfterRecovery();
                    }
                    else if (!restartSucceeded && restartFailure != null)
                    {
                        SignalChunkReturned();
                        NotifyFlushIdleWaiters(restartFailure);
                    }
                }
            }

            // Drain already-dispatched old-epoch async callbacks strictly outside _recoveryLock and never on the callback thread itself.
            if (!ReferenceEquals(t_inAsyncFailureCallbackStore, this))
            {
                lock (_storeLock)
                {
                    if (_pendingAsyncFailureCallbacks > 0 && Volatile.Read(ref _disposed) == 0)
                    {
                        OnBeforeAsyncCallbackDrainForTests?.Invoke();
                    }
                    while (_pendingAsyncFailureCallbacks > 0 && Volatile.Read(ref _disposed) == 0)
                    {
                        Monitor.Wait(_storeLock, 50);
                    }
                }
            }
        }

        private void MaybeSignalFlusher()
        {
            if (_flushHighWaterBytes == 0 ||
                Volatile.Read(ref _forceFlushAll) != 0 ||
                _chunkPool.InUseBytes >= _flushHighWaterBytes)
            {
                SignalFlusher();
            }
        }

        private void SignalFlusher()
        {
            if (Interlocked.Exchange(ref _flusherSignalPending, 1) == 0)
            {
                try
                {
                    _flusherSignal.Release();
                }
                catch (ObjectDisposedException)
                {
                    // Expected when SpillStore disposes the flusher signal during teardown
                }
            }
        }

        private void SignalChunkReturned()
        {
            Interlocked.Increment(ref _chunkReturnEpoch);
            if (Volatile.Read(ref _chunkReturnWaiters) > 0)
            {
                lock (_chunkReturnLock)
                {
                    Monitor.PulseAll(_chunkReturnLock);
                }
            }
        }

        private void ThrowIfDisposedOrFaulted()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(SpillStore));
            }
            var err = Volatile.Read(ref _terminalFailure);
            if (err != null)
            {
                throw new IOException("SpillStore is in a terminal failure state.", err);
            }
        }

        private void ThrowIfDisposedOrFaultedOrRecovering()
        {
            ThrowIfDisposedOrFaulted();
            if (Volatile.Read(ref _recovering) != 0)
            {
                throw new InvalidOperationException("SpillStore is currently recovering.");
            }
        }

        private void ThrowIfDisposedOrFaultedOrRecovering_Locked()
        {
            Debug.Assert(Monitor.IsEntered(_storeLock));
            ThrowIfDisposedOrFaultedOrRecovering();
        }

        private void ThrowIfDisposedOrFaulted_Locked()
        {
            Debug.Assert(Monitor.IsEntered(_storeLock));
            ThrowIfDisposedOrFaulted();
        }

        private static void TryDeleteFileQuietly(string path)
        {
            try
            {
                if (File.Exists(path))
                {
                    File.Delete(path);
                }
            }
            catch
            {
                // Best-effort cleanup of temporary spill file
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            try
            {
                List<SpillChunk> chunksToRetire = new List<SpillChunk>();
                lock (_storeLock)
                {
                    for (int c = 0; c < PlacementClassCount; c++)
                    {
                        if (_openChunks[c] != null)
                        {
                            chunksToRetire.Add(_openChunks[c]!);
                            _openChunks[c] = null;
                        }
                    }
                    if (_flushQueue.Count > 0)
                    {
                        chunksToRetire.AddRange(_flushQueue);
                        _flushQueue.Clear();
                    }
                    Monitor.PulseAll(_storeLock);
                }

                _shutdownCts.Cancel();
                SignalFlusher();
                SignalChunkReturned();
                NotifyFlushIdleWaiters();

                OnBeforeDisposeWaitForFlusherForTests?.Invoke();
                try
                {
                    _flusherTask.GetAwaiter().GetResult();
                }
                catch
                {
                    // Flusher shutdown exceptions are already observed/recorded.
                }

                for (int i = 0; i < chunksToRetire.Count; i++)
                {
                    RetireChunk(chunksToRetire[i]);
                }

                // Retire any remaining chunk slots cleanly.
                List<SpillChunk> leftoverChunks = new List<SpillChunk>();
                lock (_chunkPinLock)
                {
                    for (int i = 0; i < _chunkSlotCount; i++)
                    {
                        if (_chunkSlots[i].Active && _chunkSlots[i].Chunk != null)
                        {
                            leftoverChunks.Add(_chunkSlots[i].Chunk!);
                        }
                    }
                }
                for (int i = 0; i < leftoverChunks.Count; i++)
                {
                    RetireChunk(leftoverChunks[i]);
                }

                for (int i = 0; i < _scratchWriterSlots.Length; i++)
                {
                    Interlocked.Exchange(ref _scratchWriterSlots[i], null)?.Dispose();
                }

                if (_storeMetricsRegistration != null && _storeMetricsNode != null)
                {
                    _storeMetricsRegistration.Unregister(_storeMetricsNode);
                }

                WaitForDetachedBatchDrains();
            }
            finally
            {
                _remoteTier?.StopAndDrain();
            }
            OnAfterDisposeFlusherJoinedForTests?.Invoke();

            // Serialize teardown of allocator, registries, pools, and transport with ResetAfterRecovery and collector passes
            // using strict lock order: _recoveryLock -> _collectorLock -> _fileLengthLock -> leaf locks.
            string? pathToDelete;
            lock (_recoveryLock)
            {
                lock (_collectorLock)
                {
                    lock (_fileLengthLock)
                    {
                        _remoteTier?.DisposeDirectory();
                        _treeRegistry.Dispose();
                        _scatterRegistry.Dispose();
                        _tileAllocator.Dispose();
                        _chunkPool.Dispose();
                        _scratchPool.Dispose();
                        var transport = Volatile.Read(ref _transport);
                        transport.BeginRetire();
                        transport.Dispose();
                        pathToDelete = _spillFilePath;
                    }
                }
            }

            _flusherSignal.Dispose();
            _shutdownCts.Dispose();

            if (_ownsFile && !string.IsNullOrEmpty(pathToDelete))
            {
                TryDeleteFileQuietly(pathToDelete);
            }
        }
    }
}
