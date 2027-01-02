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
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using Microsoft.Extensions.Logging;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Text;

namespace FlowtideDotNet.Storage.Spill
{
    internal enum RemoteOpAdmission : byte
    {
        Admitted = 0,
        Recovering = 1,
        Disposed = 2
    }

    internal enum RemotePinAttemptOutcome : byte
    {
        Pinned = 0,
        StaleSlot = 1,
        Recovering = 2,
        Disposed = 3
    }

    /// <summary>
    /// Zero-copy PipeReader implementing IFileWithSequence over a pooled upload buffer.
    /// </summary>
    internal sealed class SequencePipeReader : PipeReader, IFileWithSequence
    {
        private readonly ReadOnlyMemory<byte> _memory;
        private ReadOnlySequence<byte> _lastReturned;
        private int _offset;
        private bool _completed;

        public SequencePipeReader(ReadOnlyMemory<byte> memory)
        {
            _memory = memory;
        }

        public ReadOnlySequence<byte> WrittenData => new ReadOnlySequence<byte>(_memory);

        public override void AdvanceTo(SequencePosition consumed) => AdvanceTo(consumed, consumed);

        public override void AdvanceTo(SequencePosition consumed, SequencePosition examined)
        {
            if (_completed)
            {
                return;
            }
            long delta = _lastReturned.Slice(0, consumed).Length;
            _offset = Math.Min(_memory.Length, _offset + (int)delta);
        }

        public override void CancelPendingRead()
        {
        }

        public override void Complete(Exception? exception = null)
        {
            _completed = true;
            _lastReturned = ReadOnlySequence<byte>.Empty;
        }

        public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            TryRead(out var result);
            return ValueTask.FromResult(result);
        }

        public override bool TryRead(out ReadResult result)
        {
            if (_completed || _offset >= _memory.Length)
            {
                _lastReturned = ReadOnlySequence<byte>.Empty;
                result = new ReadResult(ReadOnlySequence<byte>.Empty, isCanceled: false, isCompleted: true);
                return true;
            }

            _lastReturned = new ReadOnlySequence<byte>(_memory.Slice(_offset));
            result = new ReadResult(_lastReturned, isCanceled: false, isCompleted: true);
            return true;
        }
    }

    /// <summary>
    /// Tier-2 ephemeral remote spill coordinator backed by Reservoir storage providers.
    /// </summary>
    internal sealed partial class SpillRemoteTier
    {
        private const int MaxConcurrentDeletes = 4;

        internal readonly struct WholeBlobTargetRange
        {
            public readonly long BlobOffset;
            public readonly int Length;
            public readonly int DestOffset;

            public WholeBlobTargetRange(long blobOffset, int length, int destOffset)
            {
                BlobOffset = blobOffset;
                Length = length;
                DestOffset = destOffset;
            }
        }

        private readonly struct PendingDeleteItem
        {
            public readonly uint SlotId;
            public readonly uint Generation;
            public readonly ulong FileId;
            public readonly int Attempts;
            public readonly long NextAttemptTickMs;

            public PendingDeleteItem(uint slotId, uint generation, ulong fileId, int attempts, long nextAttemptTickMs)
            {
                SlotId = slotId;
                Generation = generation;
                FileId = fileId;
                Attempts = attempts;
                NextAttemptTickMs = nextAttemptTickMs;
            }
        }

        private sealed class CallerProviderOwnerClaim
        {
            public int Active;
        }

        private sealed class RemoteMetricsNode
        {
            public readonly long Id;
            public readonly string? StreamName;
            public readonly WeakReference<SpillRemoteTier> Owner;

            public RemoteMetricsNode(long id, string? streamName, SpillRemoteTier owner)
            {
                Id = id;
                StreamName = streamName;
                Owner = new WeakReference<SpillRemoteTier>(owner);
            }
        }

        private sealed class SharedRemoteMetricsRegistration
        {
            private readonly ConcurrentDictionary<long, RemoteMetricsNode> _active = new();
            private long _nextId;

            public SharedRemoteMetricsRegistration(Meter meter)
            {
                meter.CreateObservableGauge("flowtide_spill_remote_bytes", () => Observe(static t => t._directory.AllocatedBytes), "bytes");
                meter.CreateObservableGauge("flowtide_spill_remote_live_bytes", () => Observe(static t => t._directory.LiveBytes), "bytes");
                meter.CreateObservableGauge("flowtide_spill_remote_blobs", () => Observe(static t => t._directory.ActiveBlobCount));
                meter.CreateObservableGauge("flowtide_spill_remote_deleting_bytes", () => Observe(static t => t._directory.DeletingBytes), "bytes");
                meter.CreateObservableCounter("flowtide_spill_remote_offload_bytes_total", () => Observe(static t => t.OffloadBytesTotal), "bytes");
                meter.CreateObservableCounter("flowtide_spill_remote_offload_blobs_total", () => Observe(static t => t.OffloadBlobsTotal));
                meter.CreateObservableCounter("flowtide_spill_remote_read_bytes_total", () => Observe(static t => t.ReadBytesTotal), "bytes");
                meter.CreateObservableCounter("flowtide_spill_remote_read_requests_total", () => Observe(static t => t.ReadRequestsTotal));
                meter.CreateObservableCounter("flowtide_spill_remote_delete_blobs_total", () => Observe(static t => t.DeleteBlobsTotal));
                meter.CreateObservableCounter("flowtide_spill_remote_failures_total", ObserveFailuresByOp);
                meter.CreateObservableGauge("flowtide_spill_remote_read_cache_bytes", () => Observe(static t => t.ReadCacheBytes), "bytes");
                meter.CreateObservableCounter("flowtide_spill_remote_read_cache_hits_total", () => Observe(static t => t.ReadCacheHitsTotal));
                meter.CreateObservableCounter("flowtide_spill_remote_read_cache_misses_total", () => Observe(static t => t.ReadCacheMissesTotal));
            }

            public RemoteMetricsNode Register(SpillRemoteTier owner, string? streamName)
            {
                long id = Interlocked.Increment(ref _nextId);
                var node = new RemoteMetricsNode(id, string.IsNullOrEmpty(streamName) ? null : streamName, owner);
                _active[id] = node;
                return node;
            }

            public void Unregister(RemoteMetricsNode node) => _active.TryRemove(node.Id, out _);

            private IEnumerable<Measurement<long>> Observe(Func<SpillRemoteTier, long> selector)
            {
                if (_active.IsEmpty)
                {
                    return Array.Empty<Measurement<long>>();
                }
                List<Measurement<long>>? results = null;
                foreach (var kvp in _active)
                {
                    var node = kvp.Value;
                    if (!node.Owner.TryGetTarget(out var tier) || Volatile.Read(ref tier._disposed) != 0)
                    {
                        _active.TryRemove(kvp.Key, out _);
                        continue;
                    }
                    long val = selector(tier);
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

            private IEnumerable<Measurement<long>> ObserveFailuresByOp()
            {
                if (_active.IsEmpty)
                {
                    return Array.Empty<Measurement<long>>();
                }
                List<Measurement<long>>? results = null;
                foreach (var kvp in _active)
                {
                    var node = kvp.Value;
                    if (!node.Owner.TryGetTarget(out var tier) || Volatile.Read(ref tier._disposed) != 0)
                    {
                        _active.TryRemove(kvp.Key, out _);
                        continue;
                    }
                    results ??= new List<Measurement<long>>();
                    AddFailureOp(results, node.StreamName, "read", Volatile.Read(ref tier._readFailuresTotal));
                    AddFailureOp(results, node.StreamName, "upload", Volatile.Read(ref tier._uploadFailuresTotal));
                    AddFailureOp(results, node.StreamName, "delete", Volatile.Read(ref tier._deleteFailuresTotal));
                    AddFailureOp(results, node.StreamName, "compaction", Volatile.Read(ref tier._compactionFailuresTotal));
                    AddFailureOp(results, node.StreamName, "init", Volatile.Read(ref tier._initFailuresTotal));
                    AddFailureOp(results, node.StreamName, "sweep", Volatile.Read(ref tier._sweepFailuresTotal));
                }
                return results ?? (IEnumerable<Measurement<long>>)Array.Empty<Measurement<long>>();
            }

            private static void AddFailureOp(List<Measurement<long>> results, string? streamName, string op, long value)
            {
                if (streamName != null)
                {
                    results.Add(new Measurement<long>(
                        value,
                        new KeyValuePair<string, object?>("stream", streamName),
                        new KeyValuePair<string, object?>("op", op)));
                }
                else
                {
                    results.Add(new Measurement<long>(value, new KeyValuePair<string, object?>("op", op)));
                }
            }
        }

        private static readonly ConditionalWeakTable<IReservoirStorageProvider, CallerProviderOwnerClaim> s_callerOwnedClaims = new();
        private static readonly ConditionalWeakTable<Meter, SharedRemoteMetricsRegistration> s_remoteMeterRegistrations = new();

        private readonly SpillStore _store;
        private readonly IMemoryAllocator _allocator;
        private readonly SpillStoreOptions _options;
        private readonly ILogger? _logger;
        private readonly IReservoirStorageProvider _provider;
        private readonly Func<IReservoirStorageProvider>? _providerFactory;
        private readonly IReservoirRangeReadProvider? _rangeProvider;
        private readonly SpillRemoteReadCache? _readCache;
        private readonly bool _ownsProvider;
        private readonly CallerProviderOwnerClaim? _ownerClaim;
        private readonly SpillRemoteBlobDirectory _directory;
        private readonly string _spillStreamName;
        private readonly string _runId;
        private readonly int _maxConsecutiveFailures;
        private readonly TimeSpan _hardCapProgressTimeout;
        private readonly SharedRemoteMetricsRegistration? _metricsRegistration;
        private readonly RemoteMetricsNode? _metricsNode;

        // Guards active remote operation admission, recovery epoch CTS swap, and drain barrier (nests _directory._lock).
        private readonly object _opGateLock = new object();
        private CancellationTokenSource _epochCts = new CancellationTokenSource();
        private bool _opAdmissionClosed;
        private int _activeOps;
        private int _disposed;

        private readonly SemaphoreSlim _initLock = new SemaphoreSlim(1, 1);
        private volatile bool _initialized;
        private volatile bool _uploadAdmissionOpen;
        private int _hasUploadedAnyBlob;

        // Dedicated background worker state.
        private readonly CancellationTokenSource _workerCts = new CancellationTokenSource();
        private readonly SemaphoreSlim _workerSignal = new SemaphoreSlim(0, int.MaxValue);
        private int _workerSignalPending;
        private Task? _workerTask;
        private bool _proactiveDraining;
        private long _idleCompactionRequestSeq;
        private long _idleCompactionHandledSeq;

        internal bool HasPendingIdleCompactionForTests =>
            Volatile.Read(ref _idleCompactionRequestSeq) > Volatile.Read(ref _idleCompactionHandledSeq);

        private void AdvanceIdleCompactionHandledSeq(long targetSeq)
        {
            while (true)
            {
                long current = Volatile.Read(ref _idleCompactionHandledSeq);
                if (targetSeq <= current)
                {
                    return;
                }
                if (Interlocked.CompareExchange(ref _idleCompactionHandledSeq, targetSeq, current) == current)
                {
                    return;
                }
            }
        }
        private readonly long[] _offloadCursorByClass = new long[3];

        // Non-throwing delete queue (OOM fallback sets _deleteScanNeeded).
        private readonly object _deleteQueueLock = new object();
        private readonly Queue<PendingDeleteItem> _deleteQueue = new Queue<PendingDeleteItem>(32);
        private int _deleteScanNeeded;

        // Emergency hard-cap coordination & failure escalation.
        private readonly object _emergencyLock = new object();
        private bool _emergencyRequested;
        private int _emergencyActiveFlag;
        private long _pinWakeSequence;
        private long _pinBlockedAtSeq = -1;
        private int _emergencyRequestedTiles;
        private long _emergencyWaitStartTickMs;
        private long _emergencyLastProgressTickMs;
        private long _emergencyLastProgressCount;
        private long _emergencySweepPausedMs;
        private long _emergencySweepCheckTickMs;
        private long _emergencyBaselineInitFailures;
        private long _emergencyBaselineSweepFailures;
        private long _emergencyBaselineUploadFailures;
        private long _emergencyBaselineDeleteFailures;
        private long _emergencyBaselineCompactionFailures;
        private long _emergencyBaselineLocalJournalFailures;
        private SpillCapacityException? _emergencyTerminalException;
        private Exception? _lastRemoteError;

        private int _consecutiveInitFailures;
        private int _consecutiveSweepFailures;
        private int _consecutiveUploadFailures;
        private int _consecutiveDeleteFailures;
        private int _consecutiveCompactionFailures;
        private int _consecutiveLocalJournalFailures;
        private int _remoteScratchWorkInFlight;
        // 0 = clear (probe allowed), 1 = at-threshold recovery probe in flight, 2 = probe failed (latched off until activity/recovery).
        private int _idleRecoveryProbeState;
        private int _idleParked;
        private int _trimScratchOnWorkerPark;
        private long _nextInitAttemptTickMs;
        private long _nextSweepAttemptTickMs;
        private long _nextUploadAttemptTickMs;
        private long _nextCompactionAttemptTickMs;
        private long _progressSequence;

        // Metrics counters.
        private long _offloadBytesTotal;
        private long _offloadBlobsTotal;
        private long _compactionBlobsTotal;
        private long _readBytesTotal;
        private long _readRequestsTotal;
        private long _deleteBlobsTotal;
        private long _failuresTotal;
        private long _readFailuresTotal;
        private long _uploadFailuresTotal;
        private long _deleteFailuresTotal;
        private long _compactionFailuresTotal;
        private long _initFailuresTotal;
        private long _sweepFailuresTotal;
        private long _localJournalFailuresTotal;

        private readonly Func<ulong, long, Memory<byte>, CancellationToken, ValueTask>? _readRangeDirectDelegate;
        private readonly Func<ulong, int, CancellationToken, Task<PipeReader>> _openDataFilePipeDelegate;
        private readonly Func<PipeReader, CancellationToken, ValueTask<ReadResult>> _readPipeNextDelegate;
        private readonly Action _recordStreamReadFailureDelegate;

        internal Action? OnBeforeDrainWaitForTests { get; set; }
        internal Action? OnWorkerWaitingOnPinsForTests { get; set; }
        internal Action<int>? OnBeforeWorkerWaitForTests { get; set; }
        internal Action? OnAfterIdleWorkSnapshotForTests { get; set; }
        internal Func<ulong, CancellationToken, ValueTask>? OnBeforeOffloadUploadForTests { get; set; }
        internal Func<ulong, CancellationToken, ValueTask>? OnBeforeCompactionUploadForTests { get; set; }
        internal long NextCompactionAttemptTickMsForTests => Volatile.Read(ref _nextCompactionAttemptTickMs);
        internal void SetNextCompactionAttemptTickMsForTests(long tickMs) => Volatile.Write(ref _nextCompactionAttemptTickMs, tickMs);

        internal long GetOffloadCursorTile(SpillPlacementClass placementClass)
        {
            int idx = (int)placementClass;
            return (uint)idx < (uint)_offloadCursorByClass.Length ? Volatile.Read(ref _offloadCursorByClass[idx]) : 0;
        }

        internal void SetOffloadCursorTile(SpillPlacementClass placementClass, long cursorTile)
        {
            int idx = (int)placementClass;
            if ((uint)idx < (uint)_offloadCursorByClass.Length)
            {
                Volatile.Write(ref _offloadCursorByClass[idx], cursorTile >= 0 ? cursorTile : 0);
            }
        }

        internal SpillRemoteTier(
            SpillStore store,
            IMemoryAllocator allocator,
            SpillMetadataBudget metadataBudget,
            SpillStoreOptions options,
            string? spillFilePath,
            ILogger? logger,
            Meter? meter,
            string? streamName,
            Func<IReservoirStorageProvider, bool>? isDisallowedProvider = null,
            long effectiveReadCacheBytes = 0,
            SpillBufferPool? scratchPool = null)
        {
            if (options.RemoteStorageProvider != null && options.RemoteStorageProviderFactory != null)
            {
                _epochCts.Dispose();
                _initLock.Dispose();
                _workerCts.Dispose();
                _workerSignal.Dispose();
                throw new ArgumentException("RemoteStorageProvider and RemoteStorageProviderFactory cannot both be configured simultaneously.", nameof(options));
            }

            _store = store;
            _allocator = allocator;
            _options = options;
            _logger = logger;
            _maxConsecutiveFailures = Math.Max(1, options.RemoteMaxConsecutiveFailuresForTests);
            _hardCapProgressTimeout = options.RemoteHardCapProgressTimeoutForTests > TimeSpan.Zero
                ? options.RemoteHardCapProgressTimeoutForTests
                : TimeSpan.FromMinutes(3);

            string? spillDir = SpillStore.ResolveLocalSpillDirectory(options, spillFilePath);
            _localSpillDirectory = string.IsNullOrWhiteSpace(spillDir) ? null : Path.GetFullPath(spillDir);

            try
            {
                if (options.RemoteStorageProviderFactory != null)
                {
                    _providerFactory = options.RemoteStorageProviderFactory;
                    var candidate = options.RemoteStorageProviderFactory() ?? throw new InvalidOperationException("RemoteStorageProviderFactory returned null.");
                    if (isDisallowedProvider != null && isDisallowedProvider(candidate))
                    {
                        // Reject BEFORE taking ownership so ReleaseProviderOwnership never disposes Reservoir's live provider.
                        throw new ArgumentException("SpillStoreOptions.RemoteStorageProviderFactory must not return the same IReservoirStorageProvider instance used by ReservoirPersistentStorage.", nameof(options));
                    }
                    _provider = candidate;
                    _ownsProvider = true;
                }
                else if (options.RemoteStorageProvider != null)
                {
                    var candidate = options.RemoteStorageProvider;
                    if (isDisallowedProvider != null && isDisallowedProvider(candidate))
                    {
                        throw new ArgumentException("SpillStoreOptions.RemoteStorageProvider must not share the same IReservoirStorageProvider instance as ReservoirPersistentStorage.", nameof(options));
                    }
                    _provider = candidate;
                    _ownsProvider = false;
                    var claim = s_callerOwnedClaims.GetOrCreateValue(_provider);
                    if (Interlocked.CompareExchange(ref claim.Active, 1, 0) != 0)
                    {
                        throw new InvalidOperationException("A caller-owned RemoteStorageProvider instance can serve only one live SpillStore at a time. Use RemoteStorageProviderFactory when sharing SpillStoreOptions across multiple streams.");
                    }
                    _ownerClaim = claim;
                }
                else
                {
                    throw new ArgumentException("Either RemoteStorageProvider or RemoteStorageProviderFactory must be configured.", nameof(options));
                }

                _rangeProvider = _provider as IReservoirRangeReadProvider;
                _readRangeDirectDelegate = _rangeProvider != null ? ReadRangeDirectWithMetricsAsync : null;
                _openDataFilePipeDelegate = OpenDataFilePipeAsync;
                _readPipeNextDelegate = ReadPipeNextAsync;
                _recordStreamReadFailureDelegate = RecordStreamReadFailure;
                _providerTypeName = _provider.GetType().FullName ?? _provider.GetType().Name;
                _backendHint = ComputeBackendHint(_provider);
                _spillStreamName = BuildSpillStreamName(streamName);
                _runId = BuildRunId();
                _directory = new SpillRemoteBlobDirectory(
                    allocator,
                    metadataBudget,
                    options.MaxRemoteBytes,
                    options.RemoteBlobTargetBytesForTests,
                    options.RemoteMaxDeletionDebtBytesForTests);

                if (effectiveReadCacheBytes > 0 && scratchPool != null && !string.IsNullOrEmpty(_localSpillDirectory))
                {
                    try
                    {
                        _readCache = new SpillRemoteReadCache(_localSpillDirectory, _spillStreamName, _runId, effectiveReadCacheBytes, scratchPool);
                    }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                    {
                        _logger?.LogWarning(ex, "Unable to initialize optional remote spill read cache in '{LocalDir}'; continuing without local read cache.", _localSpillDirectory);
                        _readCache = null;
                    }
                }

                if (meter != null)
                {
                    _metricsRegistration = s_remoteMeterRegistrations.GetValue(meter, static m => new SharedRemoteMetricsRegistration(m));
                    _metricsNode = _metricsRegistration.Register(this, streamName);
                }
            }
            catch
            {
                if (_metricsRegistration != null && _metricsNode != null)
                {
                    _metricsRegistration.Unregister(_metricsNode);
                }
                _readCache?.Dispose();
                _directory?.Dispose();
                ReleaseProviderOwnership();
                _epochCts.Dispose();
                _initLock.Dispose();
                _workerCts.Dispose();
                _workerSignal.Dispose();
                throw;
            }
        }

        public bool SupportsRangeReads => _rangeProvider != null;
        public SpillRemoteBlobDirectory Directory => _directory;
        public string SpillStreamName => _spillStreamName;
        public string RunId => _runId;
        public bool IsInitialized => _initialized;
        public bool IsUploadAdmissionOpen => _uploadAdmissionOpen;
        public long OffloadBytesTotal => Volatile.Read(ref _offloadBytesTotal);
        public long OffloadBlobsTotal => Volatile.Read(ref _offloadBlobsTotal);
        internal long CompactionBlobsTotal => Volatile.Read(ref _compactionBlobsTotal);
        public long ReadBytesTotal => Volatile.Read(ref _readBytesTotal);
        public long ReadRequestsTotal => Volatile.Read(ref _readRequestsTotal);
        public long DeleteBlobsTotal => Volatile.Read(ref _deleteBlobsTotal);
        public long FailuresTotal => Volatile.Read(ref _failuresTotal);
        public long ReadCacheBytes => _readCache?.CurrentBytes ?? 0;
        public long ReadCacheHitsTotal => _readCache?.HitsTotal ?? 0;
        public long ReadCacheMissesTotal => _readCache?.MissesTotal ?? 0;
        internal SpillRemoteReadCache? ReadCacheForTests => _readCache;
        internal IReservoirStorageProvider ProviderForTests => _provider;

        internal void StartWorker()
        {
            if (_workerTask == null && Volatile.Read(ref _disposed) == 0)
            {
                _workerTask = Task.Run(RemoteWorkerLoopAsync);
            }
        }

        internal static string BuildSpillStreamName(string? streamName)
        {
            if (string.IsNullOrWhiteSpace(streamName))
            {
                return "__spill_default";
            }

            var sb = new StringBuilder("__spill_", 64);
            for (int i = 0; i < streamName.Length; i++)
            {
                char ch = streamName[i];
                bool valid = (ch >= 'a' && ch <= 'z')
                    || (ch >= 'A' && ch <= 'Z')
                    || (ch >= '0' && ch <= '9')
                    || ch == '-'
                    || ch == '_';
                if (sb.Length >= 64)
                {
                    break;
                }
                sb.Append(valid ? ch : '_');
            }
            return sb.ToString();
        }

        internal static string BuildRunId()
        {
            long unixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            if (unixMs < 0)
            {
                unixMs = 0;
            }
            return $"r_{unixMs:D16}_{Guid.NewGuid():N}";
        }

        public async Task InitializeAsync(CancellationToken cancellationToken = default, bool throwOnProviderFailure = true)
        {
            if (_initialized)
            {
                if (!_uploadAdmissionOpen)
                {
                    SignalWorker();
                }
                return;
            }
            var admission = TryEnterRemoteOp(out var opToken);
            if (admission == RemoteOpAdmission.Disposed)
            {
                throw new ObjectDisposedException(nameof(SpillRemoteTier));
            }
            if (admission == RemoteOpAdmission.Recovering)
            {
                if (!throwOnProviderFailure)
                {
                    _logger?.LogWarning("Remote spill initialization deferred while stream '{StreamName}' is recovering.", _spillStreamName);
                    return;
                }
                throw new InvalidOperationException("Spill store is recovering.");
            }
            try
            {
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                using var linked = cancellationToken.CanBeCanceled
                    ? CancellationTokenSource.CreateLinkedTokenSource(opToken, cancellationToken)
                    : null;
                var ct = linked?.Token ?? opToken;
                try
                {
                    await EnsureInitializedCoreAsync(ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (!throwOnProviderFailure && !ct.IsCancellationRequested && Volatile.Read(ref _disposed) == 0)
                {
                    _logger?.LogWarning(ex,
                        "Remote spill provider initialization failed for stream '{StreamName}'; continuing with local spill until remote recovers.",
                        _spillStreamName);
                    return;
                }

                // Signal worker if dead journals were acquired so cleanup runs in the background without blocking startup.
                if (!_uploadAdmissionOpen)
                {
                    SignalWorker();
                }
            }
            finally
            {
                ExitRemoteOp();
            }
        }

        private async Task EnsureInitializedCoreAsync(CancellationToken ct)
        {
            if (_initialized)
            {
                return;
            }
            await _initLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (_initialized)
                {
                    return;
                }
                try
                {
                    await _provider.InitializeAsync(new StorageProviderContext(_spillStreamName, _runId, _allocator), ct).ConfigureAwait(false);
                    EnsureOwnJournalCreated();
                    ScanDeadJournalsLocallyOnce();
                    Interlocked.Exchange(ref _consecutiveInitFailures, 0);
                    Volatile.Write(ref _nextInitAttemptTickMs, 0);
                    _initialized = true;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (ObjectDisposedException) when (Volatile.Read(ref _disposed) != 0)
                {
                    throw;
                }
                catch (Exception) when (ct.IsCancellationRequested)
                {
                    throw new OperationCanceledException(ct);
                }
                catch (Exception ex)
                {
                    var normalized = NormalizeProviderException("initialize", ex);
                    Interlocked.Increment(ref _failuresTotal);
                    Interlocked.Increment(ref _initFailuresTotal);
                    int fails = Interlocked.Increment(ref _consecutiveInitFailures);
                    Volatile.Write(ref _nextInitAttemptTickMs, Environment.TickCount64 + ComputeFailureBackoffMs(fails));
                    Volatile.Write(ref _lastRemoteError, normalized);
                    throw normalized;
                }
            }
            finally
            {
                _initLock.Release();
            }
        }

        public RemoteOpAdmission TryEnterRemoteOp(out CancellationToken opToken)
        {
            lock (_opGateLock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    opToken = default;
                    return RemoteOpAdmission.Disposed;
                }
                if (_opAdmissionClosed)
                {
                    opToken = default;
                    return RemoteOpAdmission.Recovering;
                }
                _activeOps++;
                opToken = _epochCts.Token;
                return RemoteOpAdmission.Admitted;
            }
        }

        public void ExitRemoteOp()
        {
            lock (_opGateLock)
            {
                _activeOps--;
                if (_activeOps == 0 && _opAdmissionClosed)
                {
                    Monitor.PulseAll(_opGateLock);
                }
            }
        }

        public RemotePinAttemptOutcome TryPinAndEnterReadOp(
            uint slotId,
            uint expectedGeneration,
            out ulong fileId,
            out int totalBytes,
            out CancellationToken opToken)
        {
            lock (_opGateLock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    fileId = 0;
                    totalBytes = 0;
                    opToken = default;
                    return RemotePinAttemptOutcome.Disposed;
                }
                if (_opAdmissionClosed)
                {
                    fileId = 0;
                    totalBytes = 0;
                    opToken = default;
                    return RemotePinAttemptOutcome.Recovering;
                }
                if (!_directory.TryPin(slotId, expectedGeneration, out fileId, out totalBytes))
                {
                    opToken = default;
                    return RemotePinAttemptOutcome.StaleSlot;
                }
                _activeOps++;
                opToken = _epochCts.Token;
                return RemotePinAttemptOutcome.Pinned;
            }
        }

        public bool TryPin(uint slotId, uint expectedGeneration, out ulong fileId, out int totalBytes)
        {
            return _directory.TryPin(slotId, expectedGeneration, out fileId, out totalBytes);
        }

        public bool Unpin(uint slotId, uint expectedGeneration, bool signalWorkerOnSparseLive = true)
        {
            _directory.Unpin(slotId, expectedGeneration, out bool enqueueDelete, out ulong fileId, out bool wokePinnedWaiters);
            if (enqueueDelete)
            {
                Interlocked.Increment(ref _pinWakeSequence);
                OnBlobReadyForDelete(slotId, expectedGeneration, fileId);
                return true;
            }
            if (wokePinnedWaiters)
            {
                Interlocked.Increment(ref _pinWakeSequence);
                if (signalWorkerOnSparseLive)
                {
                    SignalWorker();
                }
            }
            return false;
        }

        private void ResetIdleRecoveryProbeFlag()
        {
            if (Volatile.Read(ref _idleRecoveryProbeState) != 0)
            {
                Interlocked.Exchange(ref _idleRecoveryProbeState, 0);
            }
        }

        private void ClearIdleParkedOnForegroundActivity()
        {
            if (Volatile.Read(ref _idleParked) != 0)
            {
                Volatile.Write(ref _idleParked, 0);
            }
            if (Volatile.Read(ref _trimScratchOnWorkerPark) != 0)
            {
                Volatile.Write(ref _trimScratchOnWorkerPark, 0);
            }
        }

        internal void MarkIdleParked()
        {
            // Full barrier so the worker's post-return read in RunTracked*PassAsync's finally
            // pairs with IdleDeepClean's post-MarkIdleParked RetainedIdleBytes re-check.
            Interlocked.Exchange(ref _idleParked, 1);
        }

        internal void ClearIdleParked()
        {
            if (Volatile.Read(ref _idleParked) != 0)
            {
                Interlocked.Exchange(ref _idleParked, 0);
            }
        }

        private bool IsRemoteScratchWorkInFlight(bool priorSnapshot) =>
            priorSnapshot || Volatile.Read(ref _remoteScratchWorkInFlight) > 0;

        public void EndPublish(uint slotId, uint expectedGeneration)
        {
            _directory.EndPublish(slotId, expectedGeneration, out bool enqueueDelete, out ulong fileId, out bool wokePinnedWaiters);
            ResetIdleRecoveryProbeFlag();
            if (enqueueDelete)
            {
                Interlocked.Increment(ref _pinWakeSequence);
                OnBlobReadyForDelete(slotId, expectedGeneration, fileId);
            }
            else if (wokePinnedWaiters)
            {
                Interlocked.Increment(ref _pinWakeSequence);
                SignalWorker();
            }
        }

        public void RetireUploadingSlotToDeleting(uint slotId, uint expectedGeneration)
        {
            if (_directory.RetireUploadingSlotToDeleting(slotId, expectedGeneration, out ulong fileId))
            {
                OnBlobReadyForDelete(slotId, expectedGeneration, fileId);
            }
        }

        public void AbortUploadingSlot(uint slotId, uint expectedGeneration)
        {
            // Release a reserved slot directly when pre-upload journal persistence failed and no remote write was attempted.
            _directory.AbortUploadingSlot(slotId, expectedGeneration);
        }

        public void ReleaseRecord(uint slotId, uint expectedGeneration, int frameBytes)
        {
            // Do not clear _idleParked here: checkpoint commits free remote records without waking
            // S3FifoTableSync's idle cleaner, so clearing _idleParked would strand worker scratch.
            bool released = _directory.ReleaseRecord(slotId, expectedGeneration, frameBytes, out bool enqueueDelete, out ulong fileId, out bool unpinnedSparseLive);
            ResetIdleRecoveryProbeFlag();
            Debug.Assert(released || Volatile.Read(ref _disposed) != 0,
                $"ReleaseRecord failed for slot {slotId} gen {expectedGeneration}.");
            if (enqueueDelete)
            {
                OnBlobReadyForDelete(slotId, expectedGeneration, fileId);
            }
            else if (unpinnedSparseLive && Volatile.Read(ref _emergencyActiveFlag) != 0)
            {
                // Wake a pin-parked emergency worker (or advance pinSeqBefore during an in-flight pass) at most once per park.
                long blockedSeq = Volatile.Read(ref _pinBlockedAtSeq);
                if (blockedSeq == -1 || blockedSeq == Volatile.Read(ref _pinWakeSequence))
                {
                    Interlocked.Increment(ref _pinWakeSequence);
                    if (blockedSeq >= 0 || Volatile.Read(ref _pinBlockedAtSeq) >= 0)
                    {
                        SignalWorker();
                    }
                }
            }
            else if (_directory.ShouldTriggerProactiveCompaction())
            {
                SignalWorker();
            }
        }

        private void OnBlobReadyForDelete(uint slotId, uint expectedGeneration, ulong fileId)
        {
            Interlocked.Increment(ref _pinWakeSequence);
            // Non-throwing post-mutation delete enqueue (falls back to directory scan on managed OOM).
            try
            {
                lock (_deleteQueueLock)
                {
                    _deleteQueue.Enqueue(new PendingDeleteItem(slotId, expectedGeneration, fileId, attempts: 0, nextAttemptTickMs: 0));
                }
            }
            catch
            {
                Interlocked.Exchange(ref _deleteScanNeeded, 1);
            }
            SignalWorker();
        }

        public void OnLocalTilesChanged()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }
            ClearIdleParkedOnForegroundActivity();
            ResetIdleRecoveryProbeFlag();
            if (_options.DisableProactiveRemoteOffloadForTests)
            {
                return;
            }
            long effectiveTarget = ComputeEffectiveLocalOffloadTargetBytes();
            if (effectiveTarget > 0 && _store.LocalInUseBytes > effectiveTarget)
            {
                SignalWorker();
            }
        }

        public bool OnIdleDeepClean()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return false;
            }
            if (Volatile.Read(ref _idleParked) != 0)
            {
                Volatile.Write(ref _idleParked, 0);
            }

            // Keep idle cleanup alive while a scratch-renting remote pass is actively executing
            // or while a queued idle compaction request has not yet been consumed by the worker,
            // so S3FifoTableSync never parks before the worker's scratch buffer lease returns.
            bool workInFlight = Volatile.Read(ref _remoteScratchWorkInFlight) > 0;
            OnAfterIdleWorkSnapshotForTests?.Invoke();
            bool hasPendingIdleRequest = Volatile.Read(ref _idleCompactionRequestSeq) > Volatile.Read(ref _idleCompactionHandledSeq);
            if (!_initialized || !_uploadAdmissionOpen)
            {
                return IsRemoteScratchWorkInFlight(workInFlight);
            }
            if (Volatile.Read(ref _consecutiveDeleteFailures) >= _maxConsecutiveFailures)
            {
                if (hasPendingIdleRequest)
                {
                    SignalWorker();
                    return true;
                }
                return IsRemoteScratchWorkInFlight(workInFlight);
            }
            if (!_directory.HasActionableIdleCompaction(HasPendingDeletesOrScan()))
            {
                // Re-check _remoteScratchWorkInFlight and hasPendingIdleRequest after directory eligibility:
                // if the worker started after the entry snapshot and pinned all eligible candidates,
                // HasActionableIdleCompaction returns false while compaction holds scratch buffers.
                return hasPendingIdleRequest || IsRemoteScratchWorkInFlight(workInFlight);
            }

            // Do not permanently latch idle compaction off after transient provider or journal failures:
            // once at the failure threshold, wait out the short (<= 1 s) failure backoff, dispatch one
            // recovery probe while keeping cleanup pending until the probe finishes and its scratch is
            // trimmed, and only latch off in the worker if the recovery probe actually fails without
            // intervening healthy activity.
            bool atFailureThreshold =
                Volatile.Read(ref _consecutiveCompactionFailures) >= _maxConsecutiveFailures ||
                Volatile.Read(ref _consecutiveLocalJournalFailures) >= _maxConsecutiveFailures;
            if (atFailureThreshold)
            {
                if (hasPendingIdleRequest)
                {
                    SignalWorker();
                    return true;
                }
                if (IsRemoteScratchWorkInFlight(workInFlight))
                {
                    return true;
                }
                if (Volatile.Read(ref _idleRecoveryProbeState) == 2)
                {
                    return false;
                }
                if (RemainingDelayMs(Volatile.Read(ref _nextCompactionAttemptTickMs)) > 0)
                {
                    if (_directory.ShouldTriggerProactiveCompaction())
                    {
                        Interlocked.Increment(ref _idleCompactionRequestSeq);
                        SignalWorker();
                    }
                    return true;
                }
                Interlocked.Increment(ref _idleCompactionRequestSeq);
                SignalWorker();
                return true;
            }

            if (RemainingDelayMs(Volatile.Read(ref _nextCompactionAttemptTickMs)) > 0)
            {
                return true;
            }

            Interlocked.Increment(ref _idleCompactionRequestSeq);
            SignalWorker();
            return true;
        }

        private async ValueTask<RemoteWorkPassOutcome> RunTrackedCompactionPassAsync(
            bool emergency,
            bool deletesHealthy,
            CancellationToken workerCt)
        {
            Interlocked.Increment(ref _remoteScratchWorkInFlight);
            try
            {
                return await _store.RunRemoteCompactionPassAsync(this, emergency, deletesHealthy, workerCt).ConfigureAwait(false);
            }
            finally
            {
                // Only arm worker-park scratch trimming after SpillStore.IdleDeepClean has parked,
                // avoiding repeated trimming of the shared foreground scratch pool on active stores.
                if (Interlocked.CompareExchange(ref _idleParked, 0, 0) != 0)
                {
                    Volatile.Write(ref _trimScratchOnWorkerPark, 1);
                }
                Interlocked.Decrement(ref _remoteScratchWorkInFlight);
            }
        }

        private async ValueTask<RemoteWorkPassOutcome> RunTrackedOffloadPassAsync(
            bool emergency,
            bool deletesHealthy,
            bool compactionHealthy,
            CancellationToken workerCt)
        {
            Interlocked.Increment(ref _remoteScratchWorkInFlight);
            try
            {
                return await _store.RunRemoteOffloadPassAsync(this, emergency, deletesHealthy, compactionHealthy, workerCt).ConfigureAwait(false);
            }
            finally
            {
                // Only arm worker-park scratch trimming after SpillStore.IdleDeepClean has parked,
                // avoiding repeated trimming of the shared foreground scratch pool on active stores.
                if (Interlocked.CompareExchange(ref _idleParked, 0, 0) != 0)
                {
                    Volatile.Write(ref _trimScratchOnWorkerPark, 1);
                }
                Interlocked.Decrement(ref _remoteScratchWorkInFlight);
            }
        }

        public void SignalWorker()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }
            if (Interlocked.CompareExchange(ref _workerSignalPending, 1, 0) == 0)
            {
                try
                {
                    _workerSignal.Release();
                }
                catch
                {
                    // Ignore ObjectDisposedException racing shutdown.
                }
            }
        }

        private long ComputeEffectiveLocalOffloadTargetBytes()
        {
            long softTarget = _options.LocalOffloadTargetBytes;
            if (softTarget <= 0)
            {
                return -1;
            }
            long maxDisk = _store.MaxLocalDiskBytes;
            if (maxDisk > 0)
            {
                long capped = maxDisk - (maxDisk / 4L);
                return Math.Min(softTarget, capped);
            }
            return softTarget;
        }

        internal bool IsHealthyAndProgressingForHardCap
        {
            get
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return false;
                }
                long now = Environment.TickCount64;
                long currentProgress = Volatile.Read(ref _progressSequence);
                bool sweepActive = Volatile.Read(ref _sweepActiveCount) > 0;
                lock (_emergencyLock)
                {
                    if (!_emergencyRequested || _emergencyTerminalException != null)
                    {
                        return false;
                    }
                    if (currentProgress != _emergencyLastProgressCount)
                    {
                        _emergencyLastProgressCount = currentProgress;
                        _emergencyLastProgressTickMs = now;
                        _emergencySweepPausedMs = 0;
                        _emergencySweepCheckTickMs = now;
                    }
                    else
                    {
                        if (sweepActive)
                        {
                            _emergencySweepPausedMs += Math.Max(0, now - _emergencySweepCheckTickMs);
                        }
                        _emergencySweepCheckTickMs = now;
                    }
                    var escalated = CheckPersistentFailureEscalation_Locked(_emergencyRequestedTiles, pageKey: null, now);
                    if (escalated != null)
                    {
                        _emergencyTerminalException = escalated;
                        return false;
                    }
                    return true;
                }
            }
        }

        internal bool RequestEmergencyOffloadAndCheckProgress(
            int requestedTileCount,
            long? pageKey,
            out bool remotePermanentlyFailed,
            out SpillCapacityException? remoteFailureException)
        {
            remotePermanentlyFailed = false;
            remoteFailureException = null;

            if (Volatile.Read(ref _disposed) != 0)
            {
                return false;
            }

            long now = Environment.TickCount64;
            long currentProgress = Volatile.Read(ref _progressSequence);
            bool sweepActive = Volatile.Read(ref _sweepActiveCount) > 0;
            bool shouldSignal = false;

            lock (_emergencyLock)
            {
                if (_emergencyTerminalException != null)
                {
                    remotePermanentlyFailed = true;
                    remoteFailureException = _emergencyTerminalException;
                    return false;
                }

                if (!_emergencyRequested)
                {
                    _emergencyRequested = true;
                    Volatile.Write(ref _emergencyActiveFlag, 1);
                    Interlocked.Increment(ref _pinWakeSequence);
                    _emergencyRequestedTiles = Math.Max(1, requestedTileCount);
                    _emergencyWaitStartTickMs = now;
                    _emergencyLastProgressTickMs = now;
                    _emergencyLastProgressCount = currentProgress;
                    _emergencySweepPausedMs = 0;
                    _emergencySweepCheckTickMs = now;
                    _emergencyBaselineInitFailures = Volatile.Read(ref _initFailuresTotal);
                    _emergencyBaselineSweepFailures = Volatile.Read(ref _sweepFailuresTotal);
                    _emergencyBaselineUploadFailures = Volatile.Read(ref _uploadFailuresTotal);
                    _emergencyBaselineDeleteFailures = Volatile.Read(ref _deleteFailuresTotal);
                    _emergencyBaselineCompactionFailures = Volatile.Read(ref _compactionFailuresTotal);
                    _emergencyBaselineLocalJournalFailures = Volatile.Read(ref _localJournalFailuresTotal);
                    shouldSignal = true;
                }
                else
                {
                    if (requestedTileCount > _emergencyRequestedTiles)
                    {
                        _emergencyRequestedTiles = requestedTileCount;
                        shouldSignal = Volatile.Read(ref _pinBlockedAtSeq) != Volatile.Read(ref _pinWakeSequence);
                    }
                    if (currentProgress != _emergencyLastProgressCount)
                    {
                        _emergencyLastProgressCount = currentProgress;
                        _emergencyLastProgressTickMs = now;
                        _emergencySweepPausedMs = 0;
                        _emergencySweepCheckTickMs = now;
                    }
                    else
                    {
                        if (sweepActive)
                        {
                            _emergencySweepPausedMs += Math.Max(0, now - _emergencySweepCheckTickMs);
                        }
                        _emergencySweepCheckTickMs = now;
                    }
                }

                SpillCapacityException? escalated = CheckPersistentFailureEscalation_Locked(requestedTileCount, pageKey, now);
                if (escalated != null)
                {
                    _emergencyTerminalException = escalated;
                    remotePermanentlyFailed = true;
                    remoteFailureException = escalated;
                    return false;
                }
            }

            if (shouldSignal)
            {
                SignalWorker();
            }
            return true;
        }

        internal void ClearEmergencyRequestIfResolved()
        {
            if (Volatile.Read(ref _emergencyActiveFlag) == 0)
            {
                return;
            }
            lock (_emergencyLock)
            {
                _emergencyRequested = false;
                _emergencyRequestedTiles = 0;
                _emergencyTerminalException = null;
                Volatile.Write(ref _emergencyActiveFlag, 0);
                Volatile.Write(ref _pinBlockedAtSeq, -1);
            }
        }

        private SpillCapacityException? CheckPersistentFailureEscalation_Locked(int requestedTileCount, long? pageKey, long nowTickMs)
        {
            long reqBytes = (long)requestedTileCount * SpillLayout.TileSizeBytes;
            var lastErr = Volatile.Read(ref _lastRemoteError);

            // Require at least one fresh failure observed during this emergency wait so stale prior outages cannot latch permanently.
            if (Volatile.Read(ref _consecutiveInitFailures) >= _maxConsecutiveFailures &&
                Volatile.Read(ref _initFailuresTotal) > _emergencyBaselineInitFailures)
            {
                return new SpillCapacityException("MaxLocalDiskBytes", reqBytes, _store.MaxLocalDiskBytes, pageKey, innerException: lastErr);
            }
            if (Volatile.Read(ref _consecutiveSweepFailures) >= _maxConsecutiveFailures &&
                Volatile.Read(ref _sweepFailuresTotal) > _emergencyBaselineSweepFailures)
            {
                return new SpillCapacityException("MaxLocalDiskBytes", reqBytes, _store.MaxLocalDiskBytes, pageKey, innerException: lastErr);
            }
            if (Volatile.Read(ref _consecutiveUploadFailures) >= _maxConsecutiveFailures &&
                Volatile.Read(ref _uploadFailuresTotal) > _emergencyBaselineUploadFailures)
            {
                return new SpillCapacityException("MaxLocalDiskBytes", reqBytes, _store.MaxLocalDiskBytes, pageKey, innerException: lastErr);
            }
            if (Volatile.Read(ref _consecutiveDeleteFailures) >= _maxConsecutiveFailures &&
                Volatile.Read(ref _deleteFailuresTotal) > _emergencyBaselineDeleteFailures)
            {
                string resource = _directory.MaxRemoteBytes > 0 ? "MaxRemoteBytes" : "MaxLocalDiskBytes";
                long limit = _directory.MaxRemoteBytes > 0 ? _directory.MaxRemoteBytes : _store.MaxLocalDiskBytes;
                return new SpillCapacityException(resource, reqBytes, limit, pageKey, innerException: lastErr);
            }
            if (Volatile.Read(ref _consecutiveCompactionFailures) >= _maxConsecutiveFailures &&
                Volatile.Read(ref _compactionFailuresTotal) > _emergencyBaselineCompactionFailures)
            {
                string resource = _directory.MaxRemoteBytes > 0 ? "MaxRemoteBytes" : "MaxLocalDiskBytes";
                long limit = _directory.MaxRemoteBytes > 0 ? _directory.MaxRemoteBytes : _store.MaxLocalDiskBytes;
                return new SpillCapacityException(resource, reqBytes, limit, pageKey, innerException: lastErr);
            }
            if (Volatile.Read(ref _consecutiveLocalJournalFailures) >= _maxConsecutiveFailures &&
                Volatile.Read(ref _localJournalFailuresTotal) > _emergencyBaselineLocalJournalFailures)
            {
                return new SpillCapacityException("MaxLocalDiskBytes", reqBytes, _store.MaxLocalDiskBytes, pageKey, innerException: lastErr);
            }

            long effectiveStalledMs = (nowTickMs - _emergencyLastProgressTickMs) - _emergencySweepPausedMs;
            if (effectiveStalledMs >= (long)_hardCapProgressTimeout.TotalMilliseconds)
            {
                string resource = _directory.MaxRemoteBytes > 0 ? "MaxRemoteBytes" : "MaxLocalDiskBytes";
                long limit = _directory.MaxRemoteBytes > 0 ? _directory.MaxRemoteBytes : _store.MaxLocalDiskBytes;
                return new SpillCapacityException(resource, reqBytes, limit, pageKey, innerException: lastErr);
            }

            return null;
        }

        private void RecordEmergencyImpossible()
        {
            var lastErr = Volatile.Read(ref _lastRemoteError);
            bool hasRemoteCap = _directory.MaxRemoteBytes > 0;
            string budgetName = hasRemoteCap ? "MaxRemoteBytes" : "MaxLocalDiskBytes";
            long limit = hasRemoteCap ? _directory.MaxRemoteBytes : _store.MaxLocalDiskBytes;
            lock (_emergencyLock)
            {
                if (!_emergencyRequested)
                {
                    return;
                }
                long reqBytes = hasRemoteCap
                    ? _directory.RemoteBlobTargetBytes
                    : (long)_emergencyRequestedTiles * SpillLayout.TileSizeBytes;
                _emergencyTerminalException ??= new SpillCapacityException(budgetName, reqBytes, limit, pageKey: null, innerException: lastErr);
            }
        }

        internal void RecordLocalTilesFreed(int count)
        {
            if (count > 0)
            {
                Interlocked.Add(ref _progressSequence, count);
            }
        }

        internal void RecordUploadSuccess(int bytes, bool movedAny)
        {
            Interlocked.Exchange(ref _consecutiveUploadFailures, 0);
            Interlocked.Exchange(ref _consecutiveLocalJournalFailures, 0);
            ResetIdleRecoveryProbeFlag();
            Volatile.Write(ref _nextUploadAttemptTickMs, 0);
            Interlocked.Add(ref _offloadBytesTotal, bytes);
            Interlocked.Increment(ref _offloadBlobsTotal);
            if (movedAny)
            {
                Interlocked.Increment(ref _progressSequence);
            }
        }

        internal void RecordLocalJournalFailure(bool isCompaction, Exception ex)
        {
            // Keep local journal I/O errors separate from remote provider failure counters while backing off and escalating.
            _logger?.LogWarning(ex, "Local remote-spill journal persistence failed for stream '{StreamName}'.", _spillStreamName);
            Interlocked.Increment(ref _localJournalFailuresTotal);
            int fails = Interlocked.Increment(ref _consecutiveLocalJournalFailures);
            bool emergency = Volatile.Read(ref _emergencyActiveFlag) != 0;
            int backoffMs = emergency ? ComputeFailureBackoffMs(fails) : ComputeBackgroundBackoffMs(fails);
            long nextTick = Environment.TickCount64 + backoffMs;
            if (isCompaction)
            {
                Volatile.Write(ref _nextCompactionAttemptTickMs, nextTick);
            }
            else
            {
                Volatile.Write(ref _nextUploadAttemptTickMs, nextTick);
            }
            Volatile.Write(ref _lastRemoteError, ex);
        }

        internal void RecordUploadFailure(Exception ex)
        {
            var normalized = NormalizeProviderException("upload", ex);
            Interlocked.Increment(ref _failuresTotal);
            Interlocked.Increment(ref _uploadFailuresTotal);
            int fails = Interlocked.Increment(ref _consecutiveUploadFailures);
            bool emergency = Volatile.Read(ref _emergencyActiveFlag) != 0;
            int backoffMs = emergency ? ComputeFailureBackoffMs(fails) : ComputeBackgroundBackoffMs(fails);
            Volatile.Write(ref _nextUploadAttemptTickMs, Environment.TickCount64 + backoffMs);
            Volatile.Write(ref _lastRemoteError, normalized);
        }

        internal void RecordCompactionSuccess(int bytes)
        {
            Interlocked.Exchange(ref _consecutiveCompactionFailures, 0);
            Interlocked.Exchange(ref _consecutiveLocalJournalFailures, 0);
            ResetIdleRecoveryProbeFlag();
            Volatile.Write(ref _nextCompactionAttemptTickMs, 0);
            Interlocked.Increment(ref _compactionBlobsTotal);
            Interlocked.Increment(ref _progressSequence);
        }

        internal void RecordCompactionRetireOnlyProgress()
        {
            Interlocked.Exchange(ref _consecutiveCompactionFailures, 0);
            Interlocked.Exchange(ref _consecutiveLocalJournalFailures, 0);
            ResetIdleRecoveryProbeFlag();
            Volatile.Write(ref _nextCompactionAttemptTickMs, 0);
            Interlocked.Increment(ref _progressSequence);
        }

        internal void RecordCompactionFailure(Exception ex)
        {
            var normalized = NormalizeProviderException("compaction", ex);
            Interlocked.Increment(ref _failuresTotal);
            Interlocked.Increment(ref _compactionFailuresTotal);
            int fails = Interlocked.Increment(ref _consecutiveCompactionFailures);
            bool emergency = Volatile.Read(ref _emergencyActiveFlag) != 0;
            int backoffMs = emergency ? ComputeFailureBackoffMs(fails) : ComputeBackgroundBackoffMs(fails);
            Volatile.Write(ref _nextCompactionAttemptTickMs, Environment.TickCount64 + backoffMs);
            Volatile.Write(ref _lastRemoteError, normalized);
        }

        private void RecordSweepFailure(Exception ex)
        {
            Interlocked.Increment(ref _failuresTotal);
            Interlocked.Increment(ref _sweepFailuresTotal);
            int fails = Interlocked.Increment(ref _consecutiveSweepFailures);
            Volatile.Write(ref _nextSweepAttemptTickMs, Environment.TickCount64 + ComputeFailureBackoffMs(fails));
            Volatile.Write(ref _lastRemoteError, ex);
        }

        internal async ValueTask UploadBlobAsync(ulong fileId, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            Interlocked.Exchange(ref _hasUploadedAnyBlob, 1);
            var reader = new SequencePipeReader(payload);
            try
            {
                await _provider.WriteDataFileAsync(fileId, crc64: 0UL, payload.Length, isBundled: false, reader, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }
            catch (Exception ex)
            {
                throw NormalizeProviderException("upload", ex);
            }
        }

        private async Task RemoteWorkerLoopAsync()
        {
            var workerCt = _workerCts.Token;
            var deleteBatch = new List<PendingDeleteItem>(MaxConcurrentDeletes);
            var deleteTasks = new List<Task<bool>>(MaxConcurrentDeletes);
            var scanFallback = new List<(uint SlotId, uint Generation, ulong FileId)>();

            while (!workerCt.IsCancellationRequested)
            {
                // Drain accumulated semaphore permits before clearing _workerSignalPending so busy iterations never stack permits.
                while (_workerSignal.Wait(0))
                {
                }
                Interlocked.Exchange(ref _workerSignalPending, 0);

                if (Volatile.Read(ref _disposed) != 0)
                {
                    break;
                }

                // Pause background remote work while SpillStore recovery is active.
                if (_store.IsRecovering)
                {
                    await WaitWorkerSignalAsync(50, workerCt).ConfigureAwait(false);
                    continue;
                }

                bool didWork = false;
                int sleepMs = -1;
                bool emergencyActive = false;

                try
                {
                    bool hasFreshDeleteFailure;
                    bool hasFreshCompactionFailure;
                    lock (_emergencyLock)
                    {
                        emergencyActive = _emergencyRequested && _emergencyTerminalException == null;
                        hasFreshDeleteFailure = emergencyActive && Volatile.Read(ref _deleteFailuresTotal) > _emergencyBaselineDeleteFailures;
                        hasFreshCompactionFailure = emergencyActive && Volatile.Read(ref _compactionFailuresTotal) > _emergencyBaselineCompactionFailures;
                    }

                    bool hasQueuedDeletes = HasPendingDeletesOrScan();
                    bool wantsSoftOffload = !emergencyActive && ShouldRunProactiveSoftOffload();

                    // Priority 1: Initialize provider and sweep dead local journals before admitting uploads.
                    if (!_initialized)
                    {
                        if (emergencyActive || hasQueuedDeletes || wantsSoftOffload || HasPendingDeadJournals())
                        {
                            int initDelayMs = RemainingDelayMs(Volatile.Read(ref _nextInitAttemptTickMs));
                            if (initDelayMs <= 0)
                            {
                                bool initOk = await TryInitializeOnWorkerAsync(workerCt).ConfigureAwait(false);
                                if (initOk)
                                {
                                    didWork = true;
                                }
                                else
                                {
                                    int rem = RemainingDelayMs(Volatile.Read(ref _nextInitAttemptTickMs));
                                    sleepMs = MergeSleepMs(sleepMs, rem > 0 ? rem : ComputeFailureBackoffMs(Volatile.Read(ref _consecutiveInitFailures)));
                                }
                            }
                            else
                            {
                                sleepMs = MergeSleepMs(sleepMs, initDelayMs);
                            }
                        }
                    }
                    else if (!_uploadAdmissionOpen)
                    {
                        int sweepDelayMs = RemainingDelayMs(Volatile.Read(ref _nextSweepAttemptTickMs));
                        if (sweepDelayMs <= 0)
                        {
                            bool sweptAll = await SweepPendingDeadJournalsStepAsync(workerCt).ConfigureAwait(false);
                            if (sweptAll)
                            {
                                didWork = true;
                            }
                            else if (!workerCt.IsCancellationRequested)
                            {
                                int rem = RemainingDelayMs(Volatile.Read(ref _nextSweepAttemptTickMs));
                                sleepMs = MergeSleepMs(sleepMs, rem > 0 ? rem : ComputeFailureBackoffMs(Volatile.Read(ref _consecutiveSweepFailures)));
                            }
                        }
                        else
                        {
                            sleepMs = MergeSleepMs(sleepMs, sweepDelayMs);
                        }
                    }

                    // Priority 2: Drain remote delete queue first (up to 4 concurrent deletes).
                    if (_initialized && HasPendingDeletesOrScan())
                    {
                        var (deletedAny, nextDeleteDelayMs) = await DrainDeleteQueueBatchAsync(deleteBatch, deleteTasks, scanFallback, workerCt).ConfigureAwait(false);
                        if (deletedAny)
                        {
                            didWork = true;
                        }
                        if (nextDeleteDelayMs > 0)
                        {
                            sleepMs = MergeSleepMs(sleepMs, nextDeleteDelayMs);
                        }
                    }

                    bool deletesHealthy = Volatile.Read(ref _consecutiveDeleteFailures) < _maxConsecutiveFailures;
                    bool deletesEffectivelyHealthyForProbe = deletesHealthy || (emergencyActive && !hasFreshDeleteFailure && HasPendingDeletesOrScan());
                    bool compactionHealthy = Volatile.Read(ref _consecutiveCompactionFailures) < _maxConsecutiveFailures;
                    // Mirror delete fresh-failure semantics in emergency mode so a stale compaction cooldown never latches premature Impossible.
                    bool compactionHealthyForAdmission = emergencyActive
                        ? (compactionHealthy || !hasFreshCompactionFailure)
                        : true;

                    // Priority 3: Service emergency hard-cap offload requests.
                    if (_initialized && _uploadAdmissionOpen && emergencyActive)
                    {
                        int uploadDelayMs = RemainingDelayMs(Volatile.Read(ref _nextUploadAttemptTickMs));
                        if (uploadDelayMs > 0)
                        {
                            sleepMs = MergeSleepMs(sleepMs, uploadDelayMs);
                        }
                        else if (Volatile.Read(ref _pinBlockedAtSeq) == Volatile.Read(ref _pinWakeSequence))
                        {
                            // Wait for Unpin signal (bounded wake for progress timeout checks).
                            sleepMs = MergeSleepMs(sleepMs, 50);
                        }
                        else
                        {
                            Volatile.Write(ref _pinBlockedAtSeq, -1);
                            long pinSeqBefore = Volatile.Read(ref _pinWakeSequence);
                            var res = await RunTrackedOffloadPassAsync(
                                emergency: true,
                                deletesEffectivelyHealthyForProbe,
                                compactionHealthyForAdmission,
                                workerCt).ConfigureAwait(false);
                            if (res == RemoteWorkPassOutcome.Progressed)
                            {
                                Volatile.Write(ref _pinBlockedAtSeq, -1);
                                didWork = true;
                                lock (_emergencyLock)
                                {
                                    if (_emergencyRequested && _emergencyTerminalException == null &&
                                        _store.HasLocalCapacityForEmergencyTiles(_emergencyRequestedTiles))
                                    {
                                        _emergencyRequested = false;
                                        _emergencyRequestedTiles = 0;
                                        Volatile.Write(ref _emergencyActiveFlag, 0);
                                    }
                                }
                            }
                            else if (res == RemoteWorkPassOutcome.Impossible)
                            {
                                RecordEmergencyImpossible();
                            }
                            else if (res == RemoteWorkPassOutcome.DeclinedActionable)
                            {
                                // Drain deletes if any are due; otherwise recompute compaction cooldown freshly after the offload await.
                                if (!HasDueDeletes())
                                {
                                    int compDelayMs = RemainingDelayMs(Volatile.Read(ref _nextCompactionAttemptTickMs));
                                    if (compDelayMs > 0)
                                    {
                                        sleepMs = MergeSleepMs(sleepMs, compDelayMs);
                                    }
                                    else
                                    {
                                        var cmp = await RunTrackedCompactionPassAsync(emergency: true, deletesEffectivelyHealthyForProbe, workerCt).ConfigureAwait(false);
                                        if (cmp == RemoteWorkPassOutcome.Progressed)
                                        {
                                            didWork = true;
                                        }
                                        else if (cmp == RemoteWorkPassOutcome.Impossible)
                                        {
                                            RecordEmergencyImpossible();
                                        }
                                        else if (cmp == RemoteWorkPassOutcome.Failed)
                                        {
                                            int rem = RemainingDelayMs(Volatile.Read(ref _nextCompactionAttemptTickMs));
                                            sleepMs = MergeSleepMs(sleepMs, rem > 0 ? rem : 25);
                                        }
                                        else
                                        {
                                            sleepMs = MergeSleepMs(sleepMs, 25);
                                        }
                                    }
                                }
                                else
                                {
                                    didWork = true;
                                }
                            }
                            else if (res == RemoteWorkPassOutcome.DeclinedWaitingOnPins)
                            {
                                // Publish pinSeqBefore with a full barrier so concurrent releases never reorder past the re-check.
                                Interlocked.Exchange(ref _pinBlockedAtSeq, pinSeqBefore);
                                OnWorkerWaitingOnPinsForTests?.Invoke();
                                if (Volatile.Read(ref _pinWakeSequence) != pinSeqBefore)
                                {
                                    didWork = true;
                                }
                                else
                                {
                                    // Wait for Unpin signal (bounded wake for progress timeout checks).
                                    sleepMs = MergeSleepMs(sleepMs, 50);
                                }
                            }
                            else if (res == RemoteWorkPassOutcome.DeclinedTransient || res == RemoteWorkPassOutcome.NoWork)
                            {
                                sleepMs = MergeSleepMs(sleepMs, 25);
                            }
                            else if (res == RemoteWorkPassOutcome.Failed)
                            {
                                int rem = RemainingDelayMs(Volatile.Read(ref _nextUploadAttemptTickMs));
                                sleepMs = MergeSleepMs(sleepMs, rem > 0 ? rem : 25);
                            }
                        }
                    }

                    // Priority 4: Proactive and idle remote compaction.
                    long observedIdleSeq = Volatile.Read(ref _idleCompactionRequestSeq);
                    bool idleRequested = observedIdleSeq > Volatile.Read(ref _idleCompactionHandledSeq);
                    if (idleRequested && (!_initialized || !_uploadAdmissionOpen || emergencyActive || !deletesHealthy))
                    {
                        // Discard stale idle requests whenever blocked (including progressing emergency iterations) so idle work never leaks into active load.
                        AdvanceIdleCompactionHandledSeq(observedIdleSeq);
                        idleRequested = false;
                    }
                    if (!didWork && _initialized && _uploadAdmissionOpen && !emergencyActive && deletesHealthy)
                    {
                        bool shouldCompactProactive = _directory.ShouldTriggerProactiveCompaction();
                        bool shouldCompactIdle = idleRequested && _directory.ShouldTriggerIdleCompaction();
                        if (idleRequested && !shouldCompactIdle)
                        {
                            AdvanceIdleCompactionHandledSeq(observedIdleSeq);
                        }
                        if (shouldCompactProactive || shouldCompactIdle)
                        {
                            int compDelayMs = RemainingDelayMs(Volatile.Read(ref _nextCompactionAttemptTickMs));
                            if (compDelayMs > 0)
                            {
                                sleepMs = MergeSleepMs(sleepMs, compDelayMs);
                            }
                            else
                            {
                                bool isAtThresholdRecoveryProbe = shouldCompactIdle &&
                                    (Volatile.Read(ref _consecutiveCompactionFailures) >= _maxConsecutiveFailures ||
                                     Volatile.Read(ref _consecutiveLocalJournalFailures) >= _maxConsecutiveFailures);
                                if (isAtThresholdRecoveryProbe)
                                {
                                    Interlocked.Exchange(ref _idleRecoveryProbeState, 1);
                                }
                                RemoteWorkPassOutcome cmp;
                                bool probeStateUpdated = false;
                                try
                                {
                                    cmp = await RunTrackedCompactionPassAsync(
                                        emergency: false,
                                        deletesHealthy,
                                        workerCt).ConfigureAwait(false);
                                    if (isAtThresholdRecoveryProbe)
                                    {
                                        if (cmp == RemoteWorkPassOutcome.Failed)
                                        {
                                            // Latch to 2 only if no concurrent healthy activity reset 1 -> 0 while the probe ran.
                                            Interlocked.CompareExchange(ref _idleRecoveryProbeState, 2, 1);
                                        }
                                        else
                                        {
                                            Interlocked.CompareExchange(ref _idleRecoveryProbeState, 0, 1);
                                        }
                                        probeStateUpdated = true;
                                    }
                                }
                                finally
                                {
                                    if (isAtThresholdRecoveryProbe && !probeStateUpdated)
                                    {
                                        Interlocked.CompareExchange(ref _idleRecoveryProbeState, 0, 1);
                                    }
                                }
                                if (cmp == RemoteWorkPassOutcome.Progressed)
                                {
                                    didWork = true;
                                    if (shouldCompactIdle && !_directory.ShouldTriggerIdleCompaction())
                                    {
                                        AdvanceIdleCompactionHandledSeq(observedIdleSeq);
                                    }
                                }
                                else if (cmp == RemoteWorkPassOutcome.Failed)
                                {
                                    if (shouldCompactIdle)
                                    {
                                        AdvanceIdleCompactionHandledSeq(observedIdleSeq);
                                    }
                                    if (shouldCompactProactive)
                                    {
                                        int rem = RemainingDelayMs(Volatile.Read(ref _nextCompactionAttemptTickMs));
                                        sleepMs = MergeSleepMs(sleepMs, rem > 0 ? rem : 25);
                                    }
                                }
                                else if (shouldCompactIdle)
                                {
                                    // Keep idle request while pending deletes free capped compaction headroom.
                                    if (!(cmp == RemoteWorkPassOutcome.NoWork && HasPendingDeletesOrScan()))
                                    {
                                        AdvanceIdleCompactionHandledSeq(observedIdleSeq);
                                    }
                                }
                            }
                        }
                    }

                    // Priority 5: Proactive soft-target offload (with 85% hysteresis).
                    if (!didWork && _initialized && _uploadAdmissionOpen && !emergencyActive &&
                        deletesHealthy &&
                        _directory.DeletingBytes < _directory.MaxDeletionDebtBytes &&
                        ShouldRunProactiveSoftOffload())
                    {
                        int uploadDelayMs = RemainingDelayMs(Volatile.Read(ref _nextUploadAttemptTickMs));
                        if (uploadDelayMs > 0)
                        {
                            sleepMs = MergeSleepMs(sleepMs, uploadDelayMs);
                        }
                        else
                        {
                            var res = await RunTrackedOffloadPassAsync(
                                emergency: false,
                                deletesHealthy,
                                compactionHealthyForAdmission,
                                workerCt).ConfigureAwait(false);
                            if (res == RemoteWorkPassOutcome.Progressed)
                            {
                                didWork = true;
                            }
                            else if (res == RemoteWorkPassOutcome.DeclinedActionable && !HasDueDeletes())
                            {
                                int compDelayMs = RemainingDelayMs(Volatile.Read(ref _nextCompactionAttemptTickMs));
                                if (compDelayMs > 0)
                                {
                                    sleepMs = MergeSleepMs(sleepMs, compDelayMs);
                                }
                                else
                                {
                                    var cmp = await RunTrackedCompactionPassAsync(emergency: true, deletesHealthy, workerCt).ConfigureAwait(false);
                                    if (cmp == RemoteWorkPassOutcome.Progressed)
                                    {
                                        didWork = true;
                                    }
                                    else if (cmp == RemoteWorkPassOutcome.Failed)
                                    {
                                        int rem = RemainingDelayMs(Volatile.Read(ref _nextCompactionAttemptTickMs));
                                        sleepMs = MergeSleepMs(sleepMs, rem > 0 ? rem : 25);
                                    }
                                }
                            }
                            else if (res == RemoteWorkPassOutcome.NoWork || res == RemoteWorkPassOutcome.Impossible)
                            {
                                _proactiveDraining = false;
                            }
                            else if (res == RemoteWorkPassOutcome.DeclinedTransient)
                            {
                                sleepMs = MergeSleepMs(sleepMs, 25);
                            }
                            else if (res == RemoteWorkPassOutcome.Failed)
                            {
                                int rem = RemainingDelayMs(Volatile.Read(ref _nextUploadAttemptTickMs));
                                sleepMs = MergeSleepMs(sleepMs, rem > 0 ? rem : 25);
                            }
                        }
                    }
                }
                catch (OperationCanceledException) when (workerCt.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning(ex, "Unexpected remote spill worker iteration error for stream '{StreamName}'.", _spillStreamName);
                    sleepMs = MergeSleepMs(sleepMs, 50);
                }

                if (didWork)
                {
                    continue;
                }

                bool emergencyStillActive = emergencyActive && HasActiveUnfaultedEmergencyRequest();
                if (emergencyStillActive && sleepMs < 0 && _store.TerminalFailure == null)
                {
                    sleepMs = 50;
                }

                if (!emergencyStillActive &&
                    Volatile.Read(ref _idleParked) != 0 &&
                    Interlocked.Exchange(ref _trimScratchOnWorkerPark, 0) == 1)
                {
                    try
                    {
                        _store.TrimScratchPoolIdle();
                    }
                    catch (Exception ex)
                    {
                        _logger?.LogWarning(ex, "Unexpected remote spill worker scratch trim error for stream '{StreamName}'.", _spillStreamName);
                    }
                }

                OnBeforeWorkerWaitForTests?.Invoke(sleepMs);
                await WaitWorkerSignalAsync(sleepMs, workerCt).ConfigureAwait(false);
            }
        }

        private static int MergeSleepMs(int currentSleepMs, int candidateMs)
        {
            if (candidateMs <= 0)
            {
                return currentSleepMs;
            }
            return currentSleepMs < 0 ? candidateMs : Math.Min(currentSleepMs, candidateMs);
        }

        private static int RemainingDelayMs(long targetTickMs)
        {
            long diff = targetTickMs - Environment.TickCount64;
            if (diff <= 0)
            {
                return 0;
            }
            return (int)Math.Min(int.MaxValue, diff);
        }

        internal bool HasPendingDeadJournals()
        {
            lock (_journalLock)
            {
                return _deadJournalsPending.Count > 0;
            }
        }

        internal bool HasActiveEmergencyRequestForTests => HasActiveUnfaultedEmergencyRequest();

        private bool HasActiveUnfaultedEmergencyRequest()
        {
            lock (_emergencyLock)
            {
                return _emergencyRequested && _emergencyTerminalException == null;
            }
        }

        private bool ShouldRunProactiveSoftOffload()
        {
            if (_options.DisableProactiveRemoteOffloadForTests)
            {
                _proactiveDraining = false;
                return false;
            }
            long effectiveTarget = ComputeEffectiveLocalOffloadTargetBytes();
            if (effectiveTarget <= 0)
            {
                _proactiveDraining = false;
                return false;
            }
            long localBytes = _store.LocalInUseBytes;
            if (localBytes > effectiveTarget)
            {
                _proactiveDraining = true;
                return true;
            }
            if (_proactiveDraining)
            {
                long lowWater = (effectiveTarget * 85L) / 100L;
                if (localBytes > lowWater)
                {
                    return true;
                }
                _proactiveDraining = false;
            }
            return false;
        }

        private async ValueTask<bool> TryInitializeOnWorkerAsync(CancellationToken workerCt)
        {
            if (TryEnterRemoteOp(out CancellationToken opToken) != RemoteOpAdmission.Admitted)
            {
                return false;
            }
            try
            {
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(opToken, workerCt);
                await EnsureInitializedCoreAsync(linked.Token).ConfigureAwait(false);
                return _initialized;
            }
            catch (OperationCanceledException)
            {
                return false;
            }
            catch
            {
                return false;
            }
            finally
            {
                ExitRemoteOp();
            }
        }

        private bool HasPendingDeletesOrScan()
        {
            if (Volatile.Read(ref _deleteScanNeeded) != 0)
            {
                return true;
            }
            lock (_deleteQueueLock)
            {
                return _deleteQueue.Count > 0;
            }
        }

        private bool HasDueDeletes()
        {
            if (Volatile.Read(ref _deleteScanNeeded) != 0)
            {
                return true;
            }
            long now = Environment.TickCount64;
            lock (_deleteQueueLock)
            {
                foreach (var item in _deleteQueue)
                {
                    if (item.NextAttemptTickMs <= now)
                    {
                        return true;
                    }
                }
                return false;
            }
        }

        private async ValueTask<(bool DeletedAny, int NextDelayMs)> DrainDeleteQueueBatchAsync(
            List<PendingDeleteItem> batch,
            List<Task<bool>> tasks,
            List<(uint SlotId, uint Generation, ulong FileId)> scanFallback,
            CancellationToken workerCt)
        {
            batch.Clear();
            tasks.Clear();
            int nextDelayMs = -1;

            if (Interlocked.Exchange(ref _deleteScanNeeded, 0) != 0)
            {
                _directory.SnapshotDeletingSlots(scanFallback);
                lock (_deleteQueueLock)
                {
                    var existing = new HashSet<ulong>();
                    foreach (var q in _deleteQueue)
                    {
                        existing.Add(q.FileId);
                    }
                    for (int i = 0; i < scanFallback.Count; i++)
                    {
                        var s = scanFallback[i];
                        if (existing.Add(s.FileId))
                        {
                            _deleteQueue.Enqueue(new PendingDeleteItem(s.SlotId, s.Generation, s.FileId, 0, 0));
                        }
                    }
                }
            }

            long now = Environment.TickCount64;
            lock (_deleteQueueLock)
            {
                int count = _deleteQueue.Count;
                for (int i = 0; i < count; i++)
                {
                    var item = _deleteQueue.Dequeue();
                    if (batch.Count < MaxConcurrentDeletes && item.NextAttemptTickMs <= now)
                    {
                        batch.Add(item);
                    }
                    else
                    {
                        _deleteQueue.Enqueue(item);
                        if (item.NextAttemptTickMs > now)
                        {
                            int wait = (int)Math.Min(int.MaxValue, item.NextAttemptTickMs - now);
                            nextDelayMs = nextDelayMs < 0 ? wait : Math.Min(nextDelayMs, wait);
                        }
                    }
                }
            }

            if (batch.Count == 0)
            {
                return (false, nextDelayMs);
            }

            for (int i = 0; i < batch.Count; i++)
            {
                tasks.Add(ExecuteSingleDeleteAsync(batch[i], workerCt));
            }

            bool anySucceeded = false;
            for (int i = 0; i < tasks.Count; i++)
            {
                if (await tasks[i].ConfigureAwait(false))
                {
                    anySucceeded = true;
                }
            }

            // Recompute next retry delay AFTER tasks complete so newly failed re-enqueued deletes always wake the worker.
            long nowAfter = Environment.TickCount64;
            int postDelayMs = -1;
            lock (_deleteQueueLock)
            {
                foreach (var item in _deleteQueue)
                {
                    long diff = item.NextAttemptTickMs - nowAfter;
                    int wait = diff <= 0 ? 1 : (int)Math.Min(int.MaxValue, diff);
                    postDelayMs = postDelayMs < 0 ? wait : Math.Min(postDelayMs, wait);
                }
            }
            if (postDelayMs < 0 && Volatile.Read(ref _deleteScanNeeded) != 0)
            {
                postDelayMs = 1;
            }

            return (anySucceeded, postDelayMs);
        }

        private async Task<bool> ExecuteSingleDeleteAsync(PendingDeleteItem item, CancellationToken workerCt)
        {
            if (TryEnterRemoteOp(out CancellationToken opToken) != RemoteOpAdmission.Admitted)
            {
                ReenqueueDelete(item);
                return false;
            }

            try
            {
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(opToken, workerCt);
                var ct = linked.Token;
                try
                {
                    await _provider.DeleteDataFileAsync(item.FileId, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    ReenqueueDelete(item);
                    return false;
                }
                catch (Exception) when (ct.IsCancellationRequested)
                {
                    ReenqueueDelete(item);
                    return false;
                }
                catch (Exception ex) when (IsNotFoundException(ex))
                {
                    // Idempotent delete success.
                }
                catch (Exception ex)
                {
                    var normalized = NormalizeProviderException("delete", ex);
                    Interlocked.Increment(ref _failuresTotal);
                    Interlocked.Increment(ref _deleteFailuresTotal);
                    Interlocked.Increment(ref _consecutiveDeleteFailures);
                    Volatile.Write(ref _lastRemoteError, normalized);
                    int nextAttempts = item.Attempts + 1;
                    int backoffMs = Math.Min(1000, 25 << Math.Min(6, nextAttempts));
                    ReenqueueDelete(new PendingDeleteItem(item.SlotId, item.Generation, item.FileId, nextAttempts, Environment.TickCount64 + backoffMs));
                    return false;
                }

                if (_directory.CompleteDelete(item.SlotId, item.Generation))
                {
                    _readCache?.Invalidate(item.FileId);
                    OnRemoteBlobDeletedForJournal(item.FileId);
                    Interlocked.Increment(ref _deleteBlobsTotal);
                    Interlocked.Increment(ref _progressSequence);
                    Interlocked.Increment(ref _pinWakeSequence);
                }
                if (Interlocked.Exchange(ref _consecutiveDeleteFailures, 0) >= _maxConsecutiveFailures)
                {
                    ResetIdleRecoveryProbeFlag();
                    if (Volatile.Read(ref _idleParked) != 0)
                    {
                        Volatile.Write(ref _trimScratchOnWorkerPark, 1);
                    }
                    if (_directory.HasActionableIdleCompaction(HasPendingDeletesOrScan()))
                    {
                        Interlocked.Increment(ref _idleCompactionRequestSeq);
                        SignalWorker();
                    }
                }
                return true;
            }
            finally
            {
                ExitRemoteOp();
            }
        }

        private void ReenqueueDelete(PendingDeleteItem item)
        {
            try
            {
                lock (_deleteQueueLock)
                {
                    _deleteQueue.Enqueue(item);
                }
            }
            catch
            {
                Interlocked.Exchange(ref _deleteScanNeeded, 1);
            }
        }

        private static int ComputeFailureBackoffMs(int consecutiveFailures)
        {
            int shift = Math.Clamp(consecutiveFailures - 1, 0, 4);
            return Math.Min(250, 20 << shift);
        }

        private static int ComputeBackgroundBackoffMs(int consecutiveFailures)
        {
            int shift = Math.Clamp(consecutiveFailures - 1, 0, 5);
            return Math.Min(1000, 25 << shift);
        }

        private async ValueTask WaitWorkerSignalAsync(int timeoutMs, CancellationToken ct)
        {
            try
            {
                if (timeoutMs < 0)
                {
                    await _workerSignal.WaitAsync(ct).ConfigureAwait(false);
                }
                else
                {
                    await _workerSignal.WaitAsync(timeoutMs, ct).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                // Shutdown cancellation exits loop cleanly.
            }
            catch (ObjectDisposedException)
            {
                // Disposed during shutdown.
            }
        }

        public async ValueTask ReadRangeAsync(
            ulong fileId,
            int blobTotalBytes,
            long offset,
            Memory<byte> destination,
            CancellationToken cancellationToken,
            bool bypassReadCache = false)
        {
            if (destination.IsEmpty)
            {
                return;
            }

            if (_readCache != null)
            {
                if (_readCache.TryReadHit(fileId, offset, destination))
                {
                    return;
                }
                if (!bypassReadCache)
                {
                    var (served, downloadedViaStream) = await _readCache.TryDownloadAndReadAsync(
                        fileId,
                        blobTotalBytes,
                        offset,
                        destination,
                        _readRangeDirectDelegate,
                        _openDataFilePipeDelegate,
                        _readPipeNextDelegate,
                        CompletePipeQuietlyAsync,
                        cancellationToken,
                        _recordStreamReadFailureDelegate).ConfigureAwait(false);
                    if (downloadedViaStream)
                    {
                        Interlocked.Increment(ref _readRequestsTotal);
                        Interlocked.Add(ref _readBytesTotal, blobTotalBytes);
                    }
                    if (served)
                    {
                        return;
                    }
                }
            }

            if (_rangeProvider != null)
            {
                await ReadRangeDirectWithMetricsAsync(fileId, offset, destination, cancellationToken).ConfigureAwait(false);
                return;
            }

            await ReadSingleRangeViaWholeBlobStreamAsync(fileId, blobTotalBytes, offset, destination, cancellationToken).ConfigureAwait(false);
        }

        private void RecordStreamReadFailure()
        {
            Interlocked.Increment(ref _failuresTotal);
            Interlocked.Increment(ref _readFailuresTotal);
        }

        private async ValueTask ReadRangeDirectWithMetricsAsync(
            ulong fileId,
            long offset,
            Memory<byte> destination,
            CancellationToken cancellationToken)
        {
            try
            {
                await _rangeProvider!.ReadDataFileRangeAsync(fileId, offset, destination, cancellationToken).ConfigureAwait(false);
                Interlocked.Increment(ref _readRequestsTotal);
                Interlocked.Add(ref _readBytesTotal, destination.Length);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException(cancellationToken);
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref _failuresTotal);
                Interlocked.Increment(ref _readFailuresTotal);
                throw NormalizeProviderException("read", ex);
            }
        }

        private async Task ReadSingleRangeViaWholeBlobStreamAsync(
            ulong fileId,
            int blobTotalBytes,
            long offset,
            Memory<byte> destination,
            CancellationToken cancellationToken)
        {
            var reader = await OpenDataFilePipeAsync(fileId, blobTotalBytes, cancellationToken).ConfigureAwait(false);
            try
            {
                long streamPos = 0;
                int copied = 0;
                int targetLength = destination.Length;
                long targetEnd = offset + targetLength;

                while (copied < targetLength)
                {
                    ReadResult result = await ReadPipeNextAsync(reader, cancellationToken).ConfigureAwait(false);
                    if (result.IsCanceled)
                    {
                        reader.AdvanceTo(result.Buffer.End);
                        if (cancellationToken.IsCancellationRequested)
                        {
                            throw new OperationCanceledException(cancellationToken);
                        }
                        Interlocked.Increment(ref _failuresTotal);
                        Interlocked.Increment(ref _readFailuresTotal);
                        throw new IOException($"Remote provider canceled whole-blob stream read for file {fileId} without cancellation being requested.");
                    }

                    ReadOnlySequence<byte> seq = result.Buffer;
                    if (!seq.IsEmpty)
                    {
                        copied += CopySingleRangeSequence(seq, offset, targetEnd, destination, copied, ref streamPos);
                    }

                    reader.AdvanceTo(seq.End);
                    if (copied >= targetLength || streamPos >= targetEnd || result.IsCompleted)
                    {
                        break;
                    }
                }

                if (copied < targetLength)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    Interlocked.Increment(ref _failuresTotal);
                    Interlocked.Increment(ref _readFailuresTotal);
                    throw new EndOfStreamException($"Unexpected end of stream reading remote blob {fileId}: range [{offset}, +{targetLength}) received only {copied} bytes.");
                }

                Interlocked.Increment(ref _readRequestsTotal);
                Interlocked.Add(ref _readBytesTotal, copied);
            }
            finally
            {
                await CompletePipeQuietlyAsync(reader).ConfigureAwait(false);
            }
        }

        public async Task ReadRangesViaWholeBlobStreamAsync(
            ulong fileId,
            int blobTotalBytes,
            WholeBlobTargetRange[] sortedTargets,
            int targetCount,
            Memory<byte> destinationBuffer,
            CancellationToken cancellationToken)
        {
            if (targetCount == 0)
            {
                return;
            }

            if (_readCache != null && _readCache.TryReadTargetsHit(fileId, sortedTargets, targetCount, destinationBuffer))
            {
                return;
            }

            var reader = await OpenDataFilePipeAsync(fileId, blobTotalBytes, cancellationToken).ConfigureAwait(false);
            var copiedPerTarget = ArrayPool<int>.Shared.Rent(targetCount);
            Array.Clear(copiedPerTarget, 0, targetCount);
            long totalCopiedBytes = 0;

            try
            {
                long streamPos = 0;
                int firstIncomplete = 0;
                long maxNeededEnd = 0;
                for (int i = 0; i < targetCount; i++)
                {
                    long end = sortedTargets[i].BlobOffset + sortedTargets[i].Length;
                    if (end > maxNeededEnd)
                    {
                        maxNeededEnd = end;
                    }
                }

                while (firstIncomplete < targetCount)
                {
                    ReadResult result = await ReadPipeNextAsync(reader, cancellationToken).ConfigureAwait(false);
                    if (result.IsCanceled)
                    {
                        reader.AdvanceTo(result.Buffer.End);
                        if (cancellationToken.IsCancellationRequested)
                        {
                            throw new OperationCanceledException(cancellationToken);
                        }
                        Interlocked.Increment(ref _failuresTotal);
                        Interlocked.Increment(ref _readFailuresTotal);
                        throw new IOException($"Remote provider canceled whole-blob stream read for file {fileId} without cancellation being requested.");
                    }

                    ReadOnlySequence<byte> seq = result.Buffer;
                    if (!seq.IsEmpty)
                    {
                        totalCopiedBytes += CopyWholeBlobSequence(
                            seq,
                            sortedTargets,
                            targetCount,
                            copiedPerTarget,
                            destinationBuffer,
                            ref streamPos,
                            ref firstIncomplete);
                    }

                    reader.AdvanceTo(seq.End);

                    if (firstIncomplete >= targetCount || streamPos >= maxNeededEnd || result.IsCompleted)
                    {
                        break;
                    }
                }

                for (int i = 0; i < targetCount; i++)
                {
                    if (copiedPerTarget[i] < sortedTargets[i].Length)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        Interlocked.Increment(ref _failuresTotal);
                        Interlocked.Increment(ref _readFailuresTotal);
                        throw new EndOfStreamException(
                            $"Unexpected end of stream reading remote blob {fileId}: target [{sortedTargets[i].BlobOffset}, +{sortedTargets[i].Length}) received only {copiedPerTarget[i]} bytes.");
                    }
                }

                Interlocked.Increment(ref _readRequestsTotal);
                Interlocked.Add(ref _readBytesTotal, totalCopiedBytes);
            }
            finally
            {
                ArrayPool<int>.Shared.Return(copiedPerTarget);
                await CompletePipeQuietlyAsync(reader).ConfigureAwait(false);
            }
        }

        internal async Task<PipeReader> OpenDataFilePipeAsync(ulong fileId, int blobTotalBytes, CancellationToken ct)
        {
            try
            {
                return await _provider.ReadDataFileAsync(fileId, blobTotalBytes, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref _failuresTotal);
                Interlocked.Increment(ref _readFailuresTotal);
                throw NormalizeProviderException("read", ex);
            }
        }

        internal async ValueTask<ReadResult> ReadPipeNextAsync(PipeReader reader, CancellationToken ct)
        {
            try
            {
                return await reader.ReadAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref _failuresTotal);
                Interlocked.Increment(ref _readFailuresTotal);
                throw NormalizeProviderException("read", ex);
            }
        }

        internal static async ValueTask CompletePipeQuietlyAsync(PipeReader reader)
        {
            try
            {
                await reader.CompleteAsync().ConfigureAwait(false);
            }
            catch
            {
                // Suppress cleanup errors after read completion or failure.
            }
        }

        private static int CopySingleRangeSequence(
            ReadOnlySequence<byte> seq,
            long targetStart,
            long targetEnd,
            Memory<byte> destination,
            int alreadyCopied,
            ref long streamPos)
        {
            int copied = 0;
            var destSpan = destination.Span;
            foreach (var segment in seq)
            {
                int segLen = segment.Length;
                if (segLen == 0)
                {
                    continue;
                }
                long segStart = streamPos;
                long segEnd = segStart + segLen;
                long overlapStart = Math.Max(segStart, targetStart);
                long overlapEnd = Math.Min(segEnd, targetEnd);
                if (overlapEnd > overlapStart)
                {
                    int srcOff = (int)(overlapStart - segStart);
                    int dstOff = (int)(overlapStart - targetStart);
                    int copyLen = (int)(overlapEnd - overlapStart);
                    segment.Span.Slice(srcOff, copyLen).CopyTo(destSpan.Slice(dstOff, copyLen));
                    copied += copyLen;
                }
                streamPos = segEnd;
                if (alreadyCopied + copied >= destination.Length)
                {
                    break;
                }
            }
            return copied;
        }

        private static long CopyWholeBlobSequence(
            ReadOnlySequence<byte> seq,
            WholeBlobTargetRange[] sortedTargets,
            int targetCount,
            int[] copiedPerTarget,
            Memory<byte> destinationBuffer,
            ref long streamPos,
            ref int firstIncomplete)
        {
            long copied = 0;
            var destSpan = destinationBuffer.Span;
            foreach (var segment in seq)
            {
                int segLen = segment.Length;
                if (segLen == 0)
                {
                    continue;
                }
                long segStart = streamPos;
                long segEnd = segStart + segLen;
                var segSpan = segment.Span;

                for (int t = firstIncomplete; t < targetCount; t++)
                {
                    var target = sortedTargets[t];
                    if (target.BlobOffset >= segEnd)
                    {
                        break;
                    }
                    int already = copiedPerTarget[t];
                    if (already >= target.Length)
                    {
                        continue;
                    }
                    long targetStart = target.BlobOffset;
                    long targetEnd = targetStart + target.Length;
                    long overlapStart = Math.Max(segStart, targetStart);
                    long overlapEnd = Math.Min(segEnd, targetEnd);
                    if (overlapEnd > overlapStart)
                    {
                        int srcOff = (int)(overlapStart - segStart);
                        int dstOff = target.DestOffset + (int)(overlapStart - targetStart);
                        int copyLen = (int)(overlapEnd - overlapStart);
                        segSpan.Slice(srcOff, copyLen).CopyTo(destSpan.Slice(dstOff, copyLen));
                        copiedPerTarget[t] = already + copyLen;
                        copied += copyLen;
                    }
                }

                while (firstIncomplete < targetCount && copiedPerTarget[firstIncomplete] >= sortedTargets[firstIncomplete].Length)
                {
                    firstIncomplete++;
                }

                streamPos = segEnd;
            }
            return copied;
        }

        public CancellationTokenSource BeginRecoveryEpoch_UnderStoreLock()
        {
            lock (_opGateLock)
            {
                _opAdmissionClosed = true;
                var old = _epochCts;
                _epochCts = new CancellationTokenSource();
                return old;
            }
        }

        public void WaitForOldEpochOperations()
        {
            lock (_opGateLock)
            {
                while (_activeOps > 0)
                {
                    OnBeforeDrainWaitForTests?.Invoke();
                    Monitor.Wait(_opGateLock);
                }
            }
        }

        public void ReopenAdmissionAfterFailedRecovery_UnderStoreLock()
        {
            lock (_opGateLock)
            {
                if (Volatile.Read(ref _disposed) == 0)
                {
                    _opAdmissionClosed = false;
                }
            }
        }

        public void EndRecoveryEpoch_UnderStoreLock()
        {
            _readCache?.Clear();
            lock (_opGateLock)
            {
                if (Volatile.Read(ref _disposed) == 0)
                {
                    _opAdmissionClosed = false;
                }
            }

            // Reset transient failure counters and emergency latch without bypassing EnsureInitializedCoreAsync.
            Interlocked.Exchange(ref _consecutiveInitFailures, 0);
            Interlocked.Exchange(ref _consecutiveSweepFailures, 0);
            Interlocked.Exchange(ref _consecutiveUploadFailures, 0);
            Interlocked.Exchange(ref _consecutiveDeleteFailures, 0);
            Interlocked.Exchange(ref _consecutiveCompactionFailures, 0);
            Interlocked.Exchange(ref _consecutiveLocalJournalFailures, 0);
            ResetIdleRecoveryProbeFlag();
            Volatile.Write(ref _nextInitAttemptTickMs, 0);
            Volatile.Write(ref _nextSweepAttemptTickMs, 0);
            Volatile.Write(ref _nextUploadAttemptTickMs, 0);
            Volatile.Write(ref _nextCompactionAttemptTickMs, 0);
            AdvanceIdleCompactionHandledSeq(Volatile.Read(ref _idleCompactionRequestSeq));
            Interlocked.Increment(ref _pinWakeSequence);
            Volatile.Write(ref _pinBlockedAtSeq, -1);
            for (int c = 0; c < _offloadCursorByClass.Length; c++)
            {
                Volatile.Write(ref _offloadCursorByClass[c], 0);
            }
            lock (_emergencyLock)
            {
                _emergencyRequested = false;
                _emergencyRequestedTiles = 0;
                _emergencyTerminalException = null;
                Volatile.Write(ref _emergencyActiveFlag, 0);
            }
        }

        public void WakeWorkerAfterRecovery()
        {
            SignalWorker();
        }

        public void StopAndDrain()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }
            AdvanceIdleCompactionHandledSeq(Volatile.Read(ref _idleCompactionRequestSeq));

            CancellationTokenSource ctsToCancel;
            lock (_opGateLock)
            {
                _opAdmissionClosed = true;
                ctsToCancel = _epochCts;
            }

            try { ctsToCancel.Cancel(); } catch { }
            try { _workerCts.Cancel(); } catch { }
            try { _workerSignal.Release(); } catch { }

            // Await actual completion of the background worker and every in-flight provider call before freeing pools/provider.
            if (_workerTask != null)
            {
                try
                {
                    if (!_workerTask.IsCompleted)
                    {
                        OnBeforeDrainWaitForTests?.Invoke();
                    }
                    _workerTask.GetAwaiter().GetResult();
                }
                catch
                {
                    // Worker shutdown exceptions are suppressed during disposal.
                }
            }

            lock (_opGateLock)
            {
                while (_activeOps > 0)
                {
                    OnBeforeDrainWaitForTests?.Invoke();
                    Monitor.Wait(_opGateLock);
                }
            }

            try
            {
                // Dispose local read cache before deleting the own journal so crash-recovery orphan sweep stays consistent.
                try { _readCache?.Dispose(); } catch { }
                ReleaseAcquiredDeadJournalsWithoutDeleting();
                CleanupRunOnDispose();
            }
            finally
            {
                try
                {
                    if (_metricsRegistration != null && _metricsNode != null)
                    {
                        _metricsRegistration.Unregister(_metricsNode);
                    }
                }
                catch
                {
                    // Suppress metrics teardown errors during disposal.
                }

                try { ctsToCancel.Dispose(); } catch { }
                try { _workerCts.Dispose(); } catch { }
                try { _workerSignal.Dispose(); } catch { }
                try { _initLock.Dispose(); } catch { }
                ReleaseProviderOwnership();
            }
        }

        public void DisposeDirectory()
        {
            _directory.Dispose();
        }

        private void ReleaseProviderOwnership()
        {
            if (_ownsProvider)
            {
                try
                {
                    _provider?.Dispose();
                }
                catch
                {
                    // Best-effort owned provider disposal.
                }
            }
            else if (_ownerClaim != null)
            {
                Interlocked.Exchange(ref _ownerClaim.Active, 0);
            }
        }

        internal static Exception NormalizeProviderException(string opName, Exception ex)
        {
            if (ex is IOException or InvalidDataException or UnauthorizedAccessException)
            {
                return ex;
            }
            return new IOException($"Remote spill storage operation '{opName}' failed: {ex.Message}", ex);
        }
    }
}
