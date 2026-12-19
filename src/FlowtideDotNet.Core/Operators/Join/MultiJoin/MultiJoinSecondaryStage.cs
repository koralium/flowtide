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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators.Join.MultiJoin
{
    /// <summary>
    /// Per-secondary B-epsilon staging engine for a MultiJoin secondary index (<c>s{input}_{sec}</c>).
    /// </summary>
    internal sealed class MultiJoinSecondaryStage : IAsyncDisposable
    {
        private const long DefaultRootFlushBytes = 16L * 1024 * 1024;
        private const long DefaultL1FlushBytes = 64L * 1024 * 1024;
        private const long DefaultMaxGroupFlushBytes = 128L * 1024 * 1024;
        private const long DefaultMaxBufferedBytes = 1024L * 1024 * 1024;
        private const int DefaultBufferPageTargetBytes = 60 * 1024;
        private const int DefaultEmitChunkRows = 4096;
        private const int DefaultEmitChunkTargetBytes = 512 * 1024;
        private const int ConsecutiveMissBatchesToEscalate = 3;
        private const int ConsecutiveStagedMissBatchesToEscalate = 2;
        private const long CumulativeStagedMissesToEscalate = 256;
        private const int ScatterDensityThreshold = (int)DeferredInsertBuffer.EnterDensityThreshold;
        private const int ScatterMinLeafHits = 8;
        private const int ZeroMissScatterMinLeafHits = 64;
        private const long ScatterCumulativeRowsToEscalate = 32_768;
        private const int MaxSelectiveProbeRows = 4096;

        // Feature kill switch (enabled by default in production)
        internal static bool SecondaryStagingEnabled = true;

        // Per-instance test overrides (isolated per operator instance)
        internal bool? UpperLevelLockingOverrideForTests;
        internal long? MaxBytesOverrideForTests;
        internal long? RootFlushBytesOverrideForTests;
        internal long? L1FlushBytesOverrideForTests;
        internal int? BufferPageBytesOverrideForTests;
        internal int? EmitChunkRowsOverrideForTests;
        internal Action<int, int>? DrainChunkHookForTests;
        internal Action<int, int>? BeforeDrainLockWaitHookForTests;

        // Diagnostic counters for tests
        internal long SelectiveFlushCountForTests;
        internal long SelectiveFlushZeroOverlapCountForTests;
        internal long FullBarrierFlushCountForTests;
        internal long BackpressureWaitsForTests;
        internal long InFlightWaitCountForTests;

        private readonly int _inputIndex;
        private readonly int _secIndex;
        private readonly MultiJoinSecondaryIndex _secondary;
        private readonly int _keyLength;
        private readonly string _namePrefix;
        private readonly IStateManagerClient _client;
        private readonly IMemoryAllocator _allocator;
        private readonly TaskScheduler _scheduler;
        private readonly Action<float>? _recordSecondaryInsertMs;
        private readonly Action<float>? _recordBackpressureMs;
        private readonly Action<float>? _recordRootFlushMs;
        private readonly Action? _onActivated;
        private readonly object _lifecycleLock = new object();
        private readonly EventBatchData[] _singleBatch = new EventBatchData[1];

        private DataValueContainer? _cmpLeft;
        private DataValueContainer? _cmpRight;
        private DataValueContainer? _boundsScratch;
        private List<BEpsilonWorkItem>? _stolenScratch;
        private Func<EventBatchWeighted, CancellationToken, Task>? _applyChunkCallback;

        private SemaphoreSlim? _secLock;
        private BEpsilonUpperLevelLock? _upperLock;
        private IBPlusTreeUpperLevelGuardHost? _upperHost;
        private BEpsilonTreeStage? _beps;
        private Column[]? _accumCols;
        private PrimitiveList<int>? _accumWeights;
        private int[] _appendPositions = Array.Empty<int>();
        private long _accumBytes;
        private int _accumRows;
        private int _spillInFlight;
        private Task? _pendingSpillTask;
        private CancellationTokenSource? _spillCts;
        private Task? _drainTask;
        private CancellationTokenSource? _drainCts;
        private Exception? _fault;
        private volatile bool _escalated;
        private int _missStreak;
        private long _cumulativeMisses;
        private long _cumulativeScatteredRows;
        private int _sampleCounter;
        private bool _sampleNextBatch;
        private volatile bool _aborting;
        private volatile bool _disposed;

        public MultiJoinSecondaryStage(
            int inputIndex,
            int secIndex,
            MultiJoinSecondaryIndex secondary,
            int keyLength,
            IStateManagerClient client,
            IMemoryAllocator allocator,
            TaskScheduler scheduler,
            Action<float>? recordSecondaryInsertMs = null,
            Action<float>? recordBackpressureMs = null,
            Action<float>? recordRootFlushMs = null,
            Action? onActivated = null)
        {
            _inputIndex = inputIndex;
            _secIndex = secIndex;
            _secondary = secondary;
            _keyLength = keyLength;
            _namePrefix = $"stg{inputIndex}_s{secIndex}";
            _client = client;
            _allocator = allocator;
            _scheduler = scheduler;
            _recordSecondaryInsertMs = recordSecondaryInsertMs;
            _recordBackpressureMs = recordBackpressureMs;
            _recordRootFlushMs = recordRootFlushMs;
            _onActivated = onActivated;
        }

        internal void ForceEscalatedForTests() => MarkEscalated();

        private void MarkEscalated()
        {
            _escalated = true;
            _onActivated?.Invoke();
        }

        private void RecordFault(Exception ex)
        {
            Interlocked.CompareExchange(ref _fault, ex, null);
            _onActivated?.Invoke();
        }

        private void ObserveFault(Task task)
        {
            _ = task.ContinueWith(
                static (t, state) => ((MultiJoinSecondaryStage)state!).RecordFault(t.Exception!.InnerException ?? t.Exception!),
                this,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        public bool IsEscalated => _escalated;

        public bool IsDraining => Volatile.Read(ref _drainTask) != null;

        public bool HasStagedData
        {
            get
            {
                var beps = Volatile.Read(ref _beps);
                return Volatile.Read(ref _accumRows) > 0
                    || Volatile.Read(ref _spillInFlight) > 0
                    || Volatile.Read(ref _pendingSpillTask) != null
                    || (beps != null && beps.HasData)
                    || Volatile.Read(ref _drainTask) != null;
            }
        }

        public bool HasFault => Volatile.Read(ref _fault) != null;

        public long BufferedBytes
        {
            get
            {
                var beps = Volatile.Read(ref _beps);
                return Volatile.Read(ref _accumBytes) + (beps != null ? beps.TotalTrackedBytes : 0);
            }
        }

        public int BucketCount
        {
            get
            {
                var beps = Volatile.Read(ref _beps);
                return beps != null ? beps.BucketCount : 0;
            }
        }

        public bool IsAllocatedForTests => Volatile.Read(ref _beps) != null || Volatile.Read(ref _accumCols) != null;

        public long InFlightBytesForTests => Volatile.Read(ref _beps)?.InFlightBytes ?? 0;
        internal int Pass1CompactionCountForTests => Volatile.Read(ref _beps)?.Pass1CompactionCountForTests ?? 0;

        public bool IsSecondaryLockHeldForTests => _secLock != null && _secLock.CurrentCount == 0;

        /// <summary>
        /// Cleans up surviving ephemeral secondary staging page stores from a previous generation.
        /// </summary>
        public static async ValueTask CleanupEphemeralStoresAsync(
            IStateManagerClient client,
            string namePrefix,
            List<int> allColumns,
            int columnCount,
            IMemoryAllocator allocator)
        {
            for (int i = 0; i < 2; i++)
            {
                string name = $"{namePrefix}_beps_pages_{i}";
                if (client.StateExists(name))
                {
                    var store = await BEpsilonTreeStage.OpenBufferStoreAsync(client, name, allColumns, columnCount, allocator);
                    await store.Tree.Clear();
                }
            }
        }

        public void ThrowIfFaulted()
        {
            var fault = Volatile.Read(ref _fault);
            if (fault != null)
            {
                ExceptionDispatchInfo.Capture(fault).Throw();
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool ShouldSampleNextDirectApply(bool trackedPrimaryContext)
        {
            if (_sampleNextBatch)
            {
                _sampleNextBatch = false;
                return true;
            }
            return trackedPrimaryContext && (++_sampleCounter & 1) == 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsMultiLevelSecondaryTree()
            => _secondary.Writer.Tree is IBPlusTreeUpperLevelGuardHost guardHost && guardHost.RoutingDepth >= 2;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void MaybeArmNextSampleFromLeafHits(int rows, int leafHits)
        {
            if (leafHits > 0
                && (long)rows < (long)leafHits * ScatterDensityThreshold
                && (leafHits >= ScatterMinLeafHits || IsMultiLevelSecondaryTree()))
            {
                _sampleNextBatch = true;
            }
        }

        /// <summary>
        /// Evaluates direct-apply density and cache misses to decide whether to escalate this secondary index.
        /// </summary>
        public void RecordDirectApply(int rows, int leafHits, long cacheMissesDelta, bool fromStagedPrimaryDrain)
        {
            if (_escalated)
            {
                return;
            }
            if (rows < 32 || leafHits <= 0)
            {
                return;
            }

            // Gate 0-miss scatter escalation on leaf footprint (>= 64) or multi-level depth (>= 2) to keep tiny hot trees on direct apply.
            bool scattered = (long)rows < (long)leafHits * ScatterDensityThreshold;
            if (scattered)
            {
                if (leafHits >= ZeroMissScatterMinLeafHits
                    || cacheMissesDelta > 0
                    || IsMultiLevelSecondaryTree())
                {
                    _cumulativeScatteredRows += rows;
                    if (_cumulativeScatteredRows >= ScatterCumulativeRowsToEscalate)
                    {
                        MarkEscalated();
                        return;
                    }
                }
                else
                {
                    _cumulativeScatteredRows = 0;
                }
            }
            else
            {
                _cumulativeScatteredRows = 0;
            }

            if (cacheMissesDelta <= 0)
            {
                if (_missStreak > 0)
                {
                    _missStreak--;
                }
                _cumulativeMisses = 0;
                return;
            }

            if (fromStagedPrimaryDrain)
            {
                if (cacheMissesDelta * 8 < leafHits)
                {
                    _missStreak = 0;
                    _cumulativeMisses = 0;
                    return;
                }
                if (cacheMissesDelta >= 128 && cacheMissesDelta * 4 >= leafHits)
                {
                    MarkEscalated();
                    return;
                }
                _cumulativeMisses += cacheMissesDelta;
                if (cacheMissesDelta >= 16 || cacheMissesDelta * 4 >= leafHits)
                {
                    _missStreak++;
                }
                if (_missStreak >= ConsecutiveStagedMissBatchesToEscalate || _cumulativeMisses >= CumulativeStagedMissesToEscalate)
                {
                    MarkEscalated();
                }
                return;
            }

            bool significantMisses = cacheMissesDelta >= 32 && cacheMissesDelta * 4 >= leafHits;
            if (scattered && significantMisses)
            {
                if (cacheMissesDelta >= 128)
                {
                    MarkEscalated();
                    return;
                }
                _missStreak++;
                if (_missStreak >= ConsecutiveMissBatchesToEscalate)
                {
                    MarkEscalated();
                }
            }
            else if (cacheMissesDelta >= 1000 && cacheMissesDelta * 2 >= leafHits)
            {
                MarkEscalated();
            }
            else if (cacheMissesDelta >= 128 && cacheMissesDelta * 2 >= leafHits)
            {
                _missStreak++;
                if (_missStreak >= ConsecutiveStagedMissBatchesToEscalate)
                {
                    MarkEscalated();
                }
            }
            else
            {
                _missStreak = 0;
            }
        }

        private SemaphoreSlim EnsureLock()
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _secLock ??= new SemaphoreSlim(1, 1);
        }

        private BEpsilonTreeStage EnsureBEpsilon()
        {
            var existing = Volatile.Read(ref _beps);
            if (existing != null)
            {
                return existing;
            }
            EnsureLock();
            long rootFlush = RootFlushBytesOverrideForTests ?? DefaultRootFlushBytes;
            long l1Flush = Math.Max(1, L1FlushBytesOverrideForTests ?? DefaultL1FlushBytes);
            long maxGroupFlush = L1FlushBytesOverrideForTests.HasValue
                ? (l1Flush <= DefaultMaxGroupFlushBytes / 2 ? l1Flush * 2 : DefaultMaxGroupFlushBytes)
                : DefaultMaxGroupFlushBytes;
            long maxBuffered = MaxBytesOverrideForTests ?? DefaultMaxBufferedBytes;
            int bufferPageTarget = BufferPageBytesOverrideForTests ?? DefaultBufferPageTargetBytes;
            int emitChunkRows = EmitChunkRowsOverrideForTests ?? DefaultEmitChunkRows;

            var created = new BEpsilonTreeStage(
                _client,
                _allocator,
                new List<int>(_secondary.AllColumns),
                _secondary.Layout.Length,
                _namePrefix,
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: rootFlush,
                l1FlushBytes: l1Flush,
                globalMaxBufferedBytes: maxBuffered,
                bufferPageTargetBytes: bufferPageTarget,
                scheduler: _scheduler,
                emitChunkRows: emitChunkRows,
                keyBoundPrefixLength: _keyLength,
                maxGroupFlushBytes: maxGroupFlush,
                emitChunkTargetBytes: EmitChunkRowsOverrideForTests.HasValue ? 0 : DefaultEmitChunkTargetBytes);

            if (_secondary.Writer.Tree is IBPlusTreeKeyRouter<ColumnRowReference> router)
            {
                created.SetKeyRouter(router);
                bool upperLockEnabled = UpperLevelLockingOverrideForTests ?? MultiJoinOperator.StagedDefaults.UpperLevelLocking;
                if (upperLockEnabled && router is IBPlusTreeUpperLevelGuardHost host && host.SupportsConcurrentRouting)
                {
                    var upperLock = new BEpsilonUpperLevelLock();
                    _upperLock = upperLock;
                    host.UpperLevelGuard = upperLock;
                    _upperHost = host;
                    created.SetUpperLevelCascadeGuard(upperLock, host);
                }
            }
            Volatile.Write(ref _beps, created);
            return created;
        }

        private async Task ReapCompletedDrainAsync()
        {
            Task? task;
            CancellationTokenSource? cts;
            lock (_lifecycleLock)
            {
                task = _drainTask;
                if (task == null || !task.IsCompleted)
                {
                    return;
                }
                _drainTask = null;
                cts = _drainCts;
                _drainCts = null;
            }
            using var disposeCts = cts;
            try
            {
                await task;
            }
            catch (Exception ex)
            {
                RecordFault(ex);
                throw;
            }
        }

        private async Task AwaitPendingSpillAsync(CancellationToken ct)
        {
            Task? spillTask;
            CancellationTokenSource? spillCts;
            lock (_lifecycleLock)
            {
                spillTask = _pendingSpillTask;
                if (spillTask == null)
                {
                    return;
                }
                _pendingSpillTask = null;
                spillCts = _spillCts;
                _spillCts = null;
            }
            using var disposeSpillCts = spillCts;
            try
            {
                await spillTask.WaitAsync(ct);
            }
            catch (OperationCanceledException ex) when (ct.IsCancellationRequested)
            {
                if (spillCts != null)
                {
                    try
                    {
                        spillCts.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
                await spillTask.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default);
                var faultEx = spillTask.IsFaulted ? (spillTask.Exception?.InnerException ?? ex) : ex;
                RecordFault(faultEx);
                throw;
            }
            catch (Exception ex)
            {
                RecordFault(ex);
                throw;
            }
        }

        /// <summary>
        /// Stages narrow ±1 secondary deltas for changed primary rows and offloads root spills.
        /// </summary>
        public async ValueTask StageChangedBatchAsync(
            EventBatchData primaryBatch,
            PrimitiveList<int> changedRows,
            int[] changeDeltas,
            int changedCount,
            int batchCount,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (changedCount <= 0)
            {
                return;
            }
            _onActivated?.Invoke();
            ThrowIfFaulted();
            var completedSpill = Volatile.Read(ref _pendingSpillTask);
            if (completedSpill != null && completedSpill.IsCompleted)
            {
                await AwaitPendingSpillAsync(ct);
            }

            AppendChangedRowsToAccumulator(primaryBatch, changedRows.Span.Slice(0, changedCount), changeDeltas, changedCount, batchCount);

            long rootFlushBytes = RootFlushBytesOverrideForTests ?? DefaultRootFlushBytes;
            if (Volatile.Read(ref _accumBytes) >= rootFlushBytes)
            {
                await AwaitPendingSpillAsync(ct);
                ThrowIfFaulted();
                var completedDrain = Volatile.Read(ref _drainTask);
                if (completedDrain != null && completedDrain.IsCompleted)
                {
                    await ReapCompletedDrainAsync();
                }

                var beps = EnsureBEpsilon();
                Interlocked.Increment(ref _spillInFlight);
                bool spillTaskStarted = false;
                EventBatchWeighted? sealedBatch = null;
                CancellationTokenSource? spillCts = null;
                try
                {
                    var (detachedBatch, sealedBytes) = DetachAccumulatedBatch();
                    sealedBatch = detachedBatch;
                    lock (_lifecycleLock)
                    {
                        if (_aborting || _disposed)
                        {
                            throw new OperationCanceledException(ct);
                        }
                        spillCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                        var token = spillCts.Token;
                        _spillCts = spillCts;
                        var spillTask = Task.Factory.StartNew(
                            () => RunBackgroundRootSpillAsync(beps, detachedBatch, sealedBytes, token),
                            CancellationToken.None,
                            TaskCreationOptions.None,
                            _scheduler).Unwrap();
                        _pendingSpillTask = spillTask;
                        spillTaskStarted = true;
                        ObserveFault(spillTask);
                    }
                }
                catch (Exception ex)
                {
                    if (!spillTaskStarted)
                    {
                        Interlocked.Decrement(ref _spillInFlight);
                        lock (_lifecycleLock)
                        {
                            if (ReferenceEquals(_spillCts, spillCts))
                            {
                                _spillCts = null;
                                _pendingSpillTask = null;
                            }
                        }
                        spillCts?.Dispose();
                        sealedBatch?.Return();
                    }
                    RecordFault(ex);
                    throw;
                }
            }
        }

        private void AppendChangedRowsToAccumulator(
            EventBatchData primaryBatch,
            ReadOnlySpan<int> changedIndices,
            int[] changeDeltas,
            int changedCount,
            int batchCount)
        {
            var layout = _secondary.Layout;
            var cols = _accumCols;
            var weights = _accumWeights;
            if (cols == null || weights == null)
            {
                bool createdCols = cols == null;
                cols ??= new Column[layout.Length];
                try
                {
                    if (createdCols)
                    {
                        for (int c = 0; c < layout.Length; c++)
                        {
                            cols[c] = Column.Create(_allocator);
                        }
                    }
                    weights ??= new PrimitiveList<int>(_allocator);
                }
                catch (Exception ex)
                {
                    if (createdCols)
                    {
                        for (int c = 0; c < cols.Length; c++)
                        {
                            cols[c]?.Dispose();
                        }
                    }
                    RecordFault(ex);
                    throw;
                }
                Volatile.Write(ref _accumCols, cols);
                _accumWeights = weights;
            }

            try
            {
                int oldRowCount = weights.Count;
                long beforeBytes = (long)oldRowCount * sizeof(int);
                for (int c = 0; c < layout.Length; c++)
                {
                    beforeBytes += cols[c].GetByteSize();
                }

                if (changedCount == batchCount)
                {
                    for (int c = 0; c < layout.Length; c++)
                    {
                        MultiJoinTreeLookup.AppendRows(cols[c], primaryBatch.Columns[layout[c]], batchCount, ref _appendPositions);
                    }
                    weights.MoveAtIndex(oldRowCount, batchCount);
                    var dstWeights = weights.Span.Slice(oldRowCount, batchCount);
                    for (int i = 0; i < batchCount; i++)
                    {
                        dstWeights[changedIndices[i]] = changeDeltas[i];
                    }
                }
                else
                {
                    _singleBatch[0] = primaryBatch;
                    int[]? rentedBatchIds = changedCount > 256 ? ArrayPool<int>.Shared.Rent(changedCount) : null;
                    Span<int> batchIds = rentedBatchIds != null ? rentedBatchIds.AsSpan(0, changedCount) : stackalloc int[changedCount];
                    batchIds.Clear();
                    try
                    {
                        for (int c = 0; c < layout.Length; c++)
                        {
                            cols[c].AppendGatheredFromBatches(_singleBatch, layout[c], batchIds, changedIndices);
                        }
                    }
                    finally
                    {
                        _singleBatch[0] = null!;
                        if (rentedBatchIds != null)
                        {
                            ArrayPool<int>.Shared.Return(rentedBatchIds);
                        }
                    }
                    weights.MoveAtIndex(oldRowCount, changedCount);
                    changeDeltas.AsSpan(0, changedCount).CopyTo(weights.Span.Slice(oldRowCount, changedCount));
                }

                long afterBytes = (long)weights.Count * sizeof(int);
                for (int c = 0; c < layout.Length; c++)
                {
                    afterBytes += cols[c].GetByteSize();
                }
                Volatile.Write(ref _accumBytes, Volatile.Read(ref _accumBytes) + Math.Max(0, afterBytes - beforeBytes));
                Volatile.Write(ref _accumRows, Volatile.Read(ref _accumRows) + changedCount);
            }
            catch (Exception ex)
            {
                DisposeAccumulated();
                RecordFault(ex);
                throw;
            }
        }

        private (EventBatchWeighted Batch, long Bytes) DetachAccumulatedBatch()
        {
            var cols = _accumCols!;
            var weights = _accumWeights!;
            long bytes = Volatile.Read(ref _accumBytes);
            Volatile.Write(ref _accumCols, null);
            _accumWeights = null;
            Volatile.Write(ref _accumBytes, 0);
            Volatile.Write(ref _accumRows, 0);

            PrimitiveList<uint>? iterations = null;
            try
            {
                var icols = new IColumn[cols.Length];
                for (int c = 0; c < cols.Length; c++)
                {
                    icols[c] = cols[c];
                }
                iterations = new PrimitiveList<uint>(_allocator);
                var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(icols));
                batch.Rent(1);
                return (batch, bytes);
            }
            catch (Exception ex)
            {
                for (int c = 0; c < cols.Length; c++)
                {
                    cols[c].Dispose();
                }
                weights.Dispose();
                iterations?.Dispose();
                RecordFault(ex);
                throw;
            }
        }

        private void FlushAccumulatedToBEpsilon()
        {
            if (Volatile.Read(ref _accumRows) <= 0)
            {
                return;
            }
            var beps = EnsureBEpsilon();
            Interlocked.Increment(ref _spillInFlight);
            EventBatchWeighted? sealedBatch = null;
            try
            {
                var (detachedBatch, sealedBytes) = DetachAccumulatedBatch();
                sealedBatch = detachedBatch;
                beps.AddBatch(detachedBatch, sealedBytes);
            }
            catch (Exception ex)
            {
                RecordFault(ex);
                throw;
            }
            finally
            {
                sealedBatch?.Return();
                Interlocked.Decrement(ref _spillInFlight);
            }
        }

        private void DisposeAccumulated()
        {
            var cols = Interlocked.Exchange(ref _accumCols, null);
            var weights = _accumWeights;
            _accumWeights = null;
            Volatile.Write(ref _accumBytes, 0);
            Volatile.Write(ref _accumRows, 0);
            if (cols != null)
            {
                for (int c = 0; c < cols.Length; c++)
                {
                    cols[c]?.Dispose();
                }
            }
            weights?.Dispose();
        }

        private async Task RunBackgroundRootSpillAsync(BEpsilonTreeStage beps, EventBatchWeighted sealedBatch, long sealedBytes, CancellationToken ct)
        {
            try
            {
                try
                {
                    beps.AddBatch(sealedBatch, sealedBytes);
                }
                finally
                {
                    sealedBatch.Return();
                }

                ct.ThrowIfCancellationRequested();
                if (!IsDraining && !_aborting && beps.HasDrainableWork)
                {
                    StartDrain(beps);
                }

                if (beps.IsBufferBackpressured && IsDraining)
                {
                    Interlocked.Increment(ref BackpressureWaitsForTests);
                    long bpStart = Stopwatch.GetTimestamp();
                    while (beps.IsBufferBackpressured && IsDraining)
                    {
                        ThrowIfFaulted();
                        ct.ThrowIfCancellationRequested();
                        var drainTask = Volatile.Read(ref _drainTask);
                        if (drainTask == null || drainTask.IsCompleted)
                        {
                            break;
                        }
                        await Task.WhenAny(beps.WaitForBufferSpaceAsync(ct), drainTask);
                    }
                    _recordBackpressureMs?.Invoke((float)Stopwatch.GetElapsedTime(bpStart).TotalMilliseconds);
                    var completedDrain = Volatile.Read(ref _drainTask);
                    if (completedDrain != null && completedDrain.IsCompleted)
                    {
                        await ReapCompletedDrainAsync();
                    }
                    ThrowIfFaulted();
                }

                ct.ThrowIfCancellationRequested();
                await FlushLiveRawToBucketsAsync(beps, isFinalWatermarkFlush: false, ct);
            }
            catch (Exception ex)
            {
                RecordFault(ex);
                throw;
            }
            finally
            {
                Interlocked.Decrement(ref _spillInFlight);
            }
        }

        private async Task FlushLiveRawToBucketsAsync(BEpsilonTreeStage beps, bool isFinalWatermarkFlush, CancellationToken ct)
        {
            long rfStart = Stopwatch.GetTimestamp();
            BEpsilonTreeStage.RootFlushPlan plan = default;
            bool planHandedOff = false;
            try
            {
                plan = beps.DetachLiveBatchesToPlan();
                if (plan.RootSlices != null && plan.RootSlices.Count > 0)
                {
                    if (beps.HasKeyRouter)
                    {
                        bool routed = false;
                        var upperLock = _upperLock;
                        var upperHost = _upperHost;
                        if (upperLock != null && upperHost != null && ReferenceEquals(beps.KeyRouter, upperHost))
                        {
                            const int MaxWarmRounds = 32;
                            var missingPageIds = new List<long>(8);
                            HashSet<long>? previouslyWarmed = null;
                            bool countedRoute = false;
                            bool depthTooShallow = false;
                            for (int attempt = 0; attempt <= MaxWarmRounds; attempt++)
                            {
                                missingPageIds.Clear();
                                ThrowIfFaulted();
                                await upperLock.EnterReadAsync(ct);
                                try
                                {
                                    if (upperHost.RoutingDepth < 2)
                                    {
                                        depthTooShallow = true;
                                        break;
                                    }
                                    if (!countedRoute)
                                    {
                                        countedRoute = true;
                                        BEpsilonStats.Increment(ref BEpsilonStats.UpperLockRoutes);
                                    }
                                    routed = beps.TryRoutePlanFromCache(ref plan, ct, missingPageIds, allowFrontierFallback: false);
                                }
                                finally
                                {
                                    upperLock.ExitRead();
                                }
                                if (routed)
                                {
                                    break;
                                }
                                if (attempt == MaxWarmRounds || !BEpsilonTreeStage.RecordWarmBatchIfProgress(missingPageIds, ref previouslyWarmed))
                                {
                                    break;
                                }
                                await beps.WarmKeyRouterNodesAsync(missingPageIds, ct);
                            }
                            if (!routed && !depthTooShallow && beps.IsMultiLevelBufferingActive)
                            {
                                for (int fallbackAttempt = 0; fallbackAttempt < 2 && !routed; fallbackAttempt++)
                                {
                                    missingPageIds.Clear();
                                    ThrowIfFaulted();
                                    await upperLock.EnterReadAsync(ct);
                                    try
                                    {
                                        if (upperHost.RoutingDepth < 2)
                                        {
                                            depthTooShallow = true;
                                            break;
                                        }
                                        routed = beps.TryRoutePlanFromCache(ref plan, ct, missingPageIds, allowFrontierFallback: true);
                                    }
                                    finally
                                    {
                                        upperLock.ExitRead();
                                    }
                                    if (!routed && fallbackAttempt == 0 && missingPageIds.Count == 1 && missingPageIds[0] >= 0)
                                    {
                                        ct.ThrowIfCancellationRequested();
                                        await beps.WarmKeyRouterNodeAsync(missingPageIds[0]);
                                    }
                                    else
                                    {
                                        break;
                                    }
                                }
                            }
                        }
                        else
                        {
                            var secLock = EnsureLock();
                            const int MaxWarmRounds = 32;
                            var missingPageIds = new List<long>(8);
                            HashSet<long>? previouslyWarmed = null;
                            for (int attempt = 0; attempt <= MaxWarmRounds; attempt++)
                            {
                                missingPageIds.Clear();
                                await secLock.WaitAsync(ct);
                                try
                                {
                                    ThrowIfFaulted();
                                    routed = beps.TryRoutePlanFromCache(ref plan, ct, missingPageIds, allowFrontierFallback: false);
                                }
                                finally
                                {
                                    secLock.Release();
                                }
                                if (routed)
                                {
                                    break;
                                }
                                if (attempt == MaxWarmRounds || IsDraining || !BEpsilonTreeStage.RecordWarmBatchIfProgress(missingPageIds, ref previouslyWarmed))
                                {
                                    break;
                                }
                                await beps.WarmKeyRouterNodesAsync(missingPageIds, ct);
                            }
                        }
                        if (!routed)
                        {
                            plan.DirectLeafFallback = true;
                        }
                    }
                    else
                    {
                        plan.DirectLeafFallback = true;
                    }
                }

                planHandedOff = true;
                await beps.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush, _allocator, ct);
            }
            catch (Exception ex)
            {
                RecordFault(ex);
                throw;
            }
            finally
            {
                if (!planHandedOff)
                {
                    beps.DisposePlan(ref plan);
                }
                _recordRootFlushMs?.Invoke((float)Stopwatch.GetElapsedTime(rfStart).TotalMilliseconds);
            }

            try
            {
                var completedDrain = Volatile.Read(ref _drainTask);
                if (completedDrain != null && completedDrain.IsCompleted)
                {
                    await ReapCompletedDrainAsync();
                }
                ct.ThrowIfCancellationRequested();
                if (!IsDraining && !_aborting && beps.HasDrainableWork)
                {
                    StartDrain(beps);
                }
            }
            catch (Exception ex)
            {
                RecordFault(ex);
                throw;
            }
        }

        private void StartDrain(BEpsilonTreeStage beps)
        {
            lock (_lifecycleLock)
            {
                if (_aborting || _disposed || _drainTask != null)
                {
                    return;
                }
                CancellationTokenSource? cts = null;
                Task drainTask;
                try
                {
                    cts = new CancellationTokenSource();
                    var token = cts.Token;
                    _drainCts = cts;
                    drainTask = Task.Factory.StartNew(
                        () => RunDrainLoopAsync(beps, token),
                        CancellationToken.None,
                        TaskCreationOptions.None,
                        _scheduler).Unwrap();
                    _drainTask = drainTask;
                }
                catch
                {
                    _drainCts = null;
                    _drainTask = null;
                    cts?.Dispose();
                    throw;
                }
                ObserveFault(drainTask);
            }
        }

        private async Task RunDrainLoopAsync(BEpsilonTreeStage beps, CancellationToken ct)
        {
            Channel<BEpsilonChunkResult>? chunkChannel = null;
            CancellationTokenSource? producerCts = null;
            Task? producerTask = null;
            try
            {
                chunkChannel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                producerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                producerTask = Task.Factory.StartNew(
                    () => beps.RunContinuousElevatorProducerAsync(chunkChannel.Writer, _allocator, producerCts.Token, incrementalInFlightRelease: true),
                    CancellationToken.None,
                    TaskCreationOptions.None,
                    _scheduler).Unwrap();

                await foreach (var item in chunkChannel.Reader.ReadAllAsync(ct))
                {
                    var chunk = item.Chunk;
                    if (chunk == null)
                    {
                        if (item.ReleaseBytes > 0)
                        {
                            beps.ReleaseInFlightBytes(item.ReleaseBytes);
                        }
                        continue;
                    }

                    try
                    {
                        await ApplyPreSortedChunkLockedAsync(chunk, ct);
                        if (item.ReleaseBytes > 0)
                        {
                            beps.ReleasePartialInFlightBytes(item.ReleaseBytes);
                        }
                    }
                    finally
                    {
                        chunk.Return();
                    }
                }
                await producerTask;
            }
            catch (Exception ex)
            {
                RecordFault(ex);
                producerCts?.Cancel();
                await CleanupProducerAndChannelAsync(chunkChannel, producerTask);
                throw;
            }
            finally
            {
                producerCts?.Cancel();
                producerCts?.Dispose();
                beps.ClearInFlightBytes();
            }
        }

        private static async Task CleanupProducerAndChannelAsync(Channel<BEpsilonChunkResult>? chunkChannel, Task? producerTask)
        {
            if (chunkChannel != null)
            {
                while (chunkChannel.Reader.TryRead(out var leftover))
                {
                    leftover.Chunk?.Return();
                }
            }
            if (producerTask != null)
            {
                try
                {
                    await producerTask;
                }
                catch
                {
                }
            }
            if (chunkChannel != null)
            {
                while (chunkChannel.Reader.TryRead(out var leftover))
                {
                    leftover.Chunk?.Return();
                }
            }
        }

        private async Task ApplyPreSortedChunkLockedAsync(EventBatchWeighted chunk, CancellationToken ct)
        {
            int count = chunk.Count;
            if (count == 0)
            {
                return;
            }
            var secLock = EnsureLock();
            BeforeDrainLockWaitHookForTests?.Invoke(_inputIndex, _secIndex);
            await secLock.WaitAsync(ct);
            try
            {
                DrainChunkHookForTests?.Invoke(_inputIndex, _secIndex);
                var writer = _secondary.Writer;
                long started = Stopwatch.GetTimestamp();
                writer.PreparePreSorted(chunk.EventBatchData, count);
                try
                {
                    MemoryMarshal.Cast<int, MultiJoinWeight>(chunk.Weights.Span.Slice(0, count)).CopyTo(writer.Values);
                    int size = chunk.EventBatchData.GetByteSize() + count * sizeof(int);
                    await writer.PrefetchInserter!.ApplyBatchWithLeafPrefetch(
                        writer.Refs,
                        writer.Values,
                        count,
                        writer.Sorted,
                        writer.Tags,
                        new MultiJoinSecondaryMutator(writer.ColumnCount),
                        size);
                }
                finally
                {
                    writer.Release(count);
                }
                _recordSecondaryInsertMs?.Invoke((float)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
            finally
            {
                secLock.Release();
            }
        }

        /// <summary>
        /// Full visibility barrier: flushes all staged deltas for this secondary index.
        /// </summary>
        public async Task FlushAllAsync(CancellationToken ct = default)
        {
            ThrowIfFaulted();
            await AwaitPendingSpillAsync(ct);
            FlushAccumulatedToBEpsilon();
            var completedDrain = Volatile.Read(ref _drainTask);
            if (completedDrain != null && completedDrain.IsCompleted)
            {
                await ReapCompletedDrainAsync();
            }
            var beps = Volatile.Read(ref _beps);
            if (beps == null || (!beps.HasData && !IsDraining))
            {
                ClearIdleBufferTempAllocations();
                return;
            }

            Interlocked.Increment(ref FullBarrierFlushCountForTests);
            if (beps.HasLiveRawBatches)
            {
                await FlushLiveRawToBucketsAsync(beps, isFinalWatermarkFlush: true, ct);
            }
            else
            {
                beps.MarkDrainingToWatermark();
            }

            while (true)
            {
                var doneDrain = Volatile.Read(ref _drainTask);
                if (doneDrain != null && doneDrain.IsCompleted)
                {
                    await ReapCompletedDrainAsync();
                }

                if (!IsDraining)
                {
                    if (!beps.HasBufferedData || !beps.HasDrainableWork || _aborting)
                    {
                        break;
                    }
                    StartDrain(beps);
                }

                Task? drainTask;
                CancellationTokenSource? cts;
                lock (_lifecycleLock)
                {
                    drainTask = _drainTask;
                    cts = _drainCts;
                }
                if (drainTask == null)
                {
                    continue;
                }
                using var cancelReg = ct.CanBeCanceled && cts != null
                    ? ct.Register(static s =>
                    {
                        try
                        {
                            ((CancellationTokenSource)s!).Cancel();
                        }
                        catch (ObjectDisposedException)
                        {
                        }
                    }, cts)
                    : default;
                try
                {
                    await drainTask;
                }
                catch (Exception ex)
                {
                    RecordFault(ex);
                    throw;
                }
                finally
                {
                    bool owned = false;
                    lock (_lifecycleLock)
                    {
                        if (ReferenceEquals(_drainTask, drainTask))
                        {
                            _drainTask = null;
                            _drainCts = null;
                            owned = true;
                        }
                    }
                    if (owned)
                    {
                        cts?.Dispose();
                    }
                }
            }

            ThrowIfFaulted();
            if (beps.HasData)
            {
                Exception ex = ct.IsCancellationRequested
                    ? new OperationCanceledException(ct)
                    : new InvalidOperationException("Secondary staging still has unflushed data after FlushAllAsync.");
                RecordFault(ex);
                ThrowIfFaulted();
            }
            try
            {
                beps.ResetForNextWatermark();
            }
            catch (Exception ex)
            {
                RecordFault(ex);
                throw;
            }
        }

        /// <summary>
        /// Selective visibility barrier for a localized peer probe, returning a held lock lease if draining continues.
        /// </summary>
        public async Task<SemaphoreSlim?> FlushOverlappingKeysAsync(
            EventBatchData probeBatch,
            int[] probeKeyCols,
            int probeRowCount,
            CancellationToken ct = default)
        {
            ThrowIfFaulted();
            if (probeRowCount <= 0)
            {
                return null;
            }
            await AwaitPendingSpillAsync(ct);
            FlushAccumulatedToBEpsilon();
            var completedDrain = Volatile.Read(ref _drainTask);
            if (completedDrain != null && completedDrain.IsCompleted)
            {
                await ReapCompletedDrainAsync();
            }
            var beps = Volatile.Read(ref _beps);
            if (beps == null || (!beps.HasData && !IsDraining))
            {
                ClearIdleBufferTempAllocations();
                return null;
            }

            bool canSelective = probeRowCount <= MaxSelectiveProbeRows
                && probeKeyCols.Length > 0
                && probeKeyCols.Length <= _keyLength
                && AreProbeKeyColsComparable(probeBatch, probeKeyCols);
            if (!canSelective)
            {
                await FlushAllAsync(ct);
                return null;
            }

            // Route any live raw batches into key-bounded L1 buckets first.
            if (beps.HasLiveRawBatches)
            {
                await FlushLiveRawToBucketsAsync(beps, isFinalWatermarkFlush: false, ct);
            }

            int[] rentedRows = ArrayPool<int>.Shared.Rent(probeRowCount);
            try
            {
                int distinctCount = SortAndDeduplicateProbeRows(probeBatch, probeKeyCols, probeRowCount, rentedRows);
                var stolen = _stolenScratch ??= new List<BEpsilonWorkItem>();
                var boundsScratch = _boundsScratch ??= new DataValueContainer();
                try
                {
                    while (true)
                    {
                        ThrowIfFaulted();
                        var finishedDrain = Volatile.Read(ref _drainTask);
                        if (finishedDrain != null && finishedDrain.IsCompleted)
                        {
                            await ReapCompletedDrainAsync();
                        }
                        ct.ThrowIfCancellationRequested();

                        stolen.Clear();
                        bool stole = beps.TryStealOverlappingBuckets(
                            probeBatch,
                            probeKeyCols,
                            rentedRows.AsSpan(0, distinctCount),
                            boundsScratch,
                            stolen,
                            out bool shouldFullFlush,
                            out var waitForInFlight);
                        if (waitForInFlight != null)
                        {
                            Interlocked.Increment(ref InFlightWaitCountForTests);
                            var drainTask = Volatile.Read(ref _drainTask);
                            if (drainTask != null && !drainTask.IsCompleted)
                            {
                                await Task.WhenAny(waitForInFlight.WaitAsync(ct), drainTask);
                            }
                            else
                            {
                                await waitForInFlight.WaitAsync(ct);
                            }
                            ct.ThrowIfCancellationRequested();
                            continue;
                        }

                        if (shouldFullFlush)
                        {
                            await FlushAllAsync(ct);
                            return null;
                        }

                        if (stole)
                        {
                            Interlocked.Increment(ref SelectiveFlushCountForTests);
                            var applyChunk = _applyChunkCallback ??= ApplyPreSortedChunkLockedAsync;
                            int idx = 0;
                            try
                            {
                                for (; idx < stolen.Count; idx++)
                                {
                                    await beps.DrainWorkItemDirectAsync(
                                        stolen[idx],
                                        applyChunk,
                                        _allocator,
                                        ct);
                                }
                            }
                            catch (Exception ex)
                            {
                                RecordFault(ex);
                                for (int rem = idx + 1; rem < stolen.Count; rem++)
                                {
                                    beps.AbandonStolenWorkItem(stolen[rem]);
                                }
                                throw;
                            }
                        }
                        else
                        {
                            Interlocked.Increment(ref SelectiveFlushZeroOverlapCountForTests);
                        }
                        break;
                    }
                }
                finally
                {
                    stolen.Clear();
                }
            }
            finally
            {
                ArrayPool<int>.Shared.Return(rentedRows);
            }

            ThrowIfFaulted();
            var doneDrain = Volatile.Read(ref _drainTask);
            if (doneDrain != null && doneDrain.IsCompleted)
            {
                await ReapCompletedDrainAsync();
            }

            if (IsDraining)
            {
                var secLock = EnsureLock();
                await secLock.WaitAsync(ct);
                try
                {
                    ThrowIfFaulted();
                }
                catch
                {
                    secLock.Release();
                    throw;
                }
                return secLock;
            }
            ClearIdleBufferTempAllocations();
            return null;
        }

        private static bool AreProbeKeyColsComparable(EventBatchData probeBatch, int[] probeKeyCols)
        {
            var cols = probeBatch.Columns;
            for (int k = 0; k < probeKeyCols.Length; k++)
            {
                if (!BEpsilonKeyBounds.IsComparableScalarType(cols[probeKeyCols[k]].Type))
                {
                    return false;
                }
            }
            return true;
        }

        private readonly struct ProbeRowComparer : IComparer<int>
        {
            private readonly EventBatchData _batch;
            private readonly int[] _keyCols;
            private readonly DataValueContainer _left;
            private readonly DataValueContainer _right;

            public ProbeRowComparer(EventBatchData batch, int[] keyCols, DataValueContainer left, DataValueContainer right)
            {
                _batch = batch;
                _keyCols = keyCols;
                _left = left;
                _right = right;
            }

            public int Compare(int rowA, int rowB)
            {
                if (rowA == rowB)
                {
                    return 0;
                }
                var cols = _batch.Columns;
                for (int k = 0; k < _keyCols.Length; k++)
                {
                    var col = cols[_keyCols[k]];
                    col.GetValueAt(rowA, _left, default);
                    col.GetValueAt(rowB, _right, default);
                    int c = FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(_left, _right);
                    if (c != 0)
                    {
                        return c;
                    }
                }
                return 0;
            }
        }

        private int SortAndDeduplicateProbeRows(
            EventBatchData probeBatch,
            int[] probeKeyCols,
            int probeRowCount,
            int[] rentedRows)
        {
            var span = rentedRows.AsSpan(0, probeRowCount);
            for (int r = 0; r < probeRowCount; r++)
            {
                span[r] = r;
            }
            if (probeRowCount <= 1)
            {
                return probeRowCount;
            }
            var comparer = new ProbeRowComparer(
                probeBatch,
                probeKeyCols,
                _cmpLeft ??= new DataValueContainer(),
                _cmpRight ??= new DataValueContainer());
            MemoryExtensions.Sort(span, comparer);

            int write = 1;
            for (int read = 1; read < probeRowCount; read++)
            {
                if (comparer.Compare(span[read], span[write - 1]) != 0)
                {
                    span[write++] = span[read];
                }
            }
            return write;
        }

        /// <summary>
        /// Releases cached temporary FileCache serialization buffers when this secondary stage is completely idle.
        /// </summary>
        internal void ClearIdleBufferTempAllocations()
        {
            var beps = Volatile.Read(ref _beps);
            if (beps != null
                && !beps.HasData
                && !IsDraining
                && Volatile.Read(ref _spillInFlight) == 0
                && Volatile.Read(ref _pendingSpillTask) == null)
            {
                beps.ClearIdleBufferTempAllocations();
            }
        }

        private void ResetEscalationState()
        {
            _escalated = false;
            _missStreak = 0;
            _cumulativeMisses = 0;
            _cumulativeScatteredRows = 0;
            _sampleCounter = 0;
            _sampleNextBatch = false;
        }

        /// <summary>
        /// Resets escalation at watermark boundaries after all staged secondary data has been flushed.
        /// </summary>
        public void ClearEscalationForWatermark()
        {
            ResetEscalationState();
            ClearIdleBufferTempAllocations();
        }

        public async Task AbortAsync()
        {
            CancellationTokenSource? spillCts;
            Task? spillTask;
            CancellationTokenSource? initialDrainCts;
            lock (_lifecycleLock)
            {
                _aborting = true;
                spillCts = _spillCts;
                spillTask = _pendingSpillTask;
                _spillCts = null;
                _pendingSpillTask = null;
                initialDrainCts = _drainCts;
            }
            try
            {
                if (spillCts != null)
                {
                    try
                    {
                        spillCts.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
                // Cancel any active drain now to break backpressure waits inside spillTask.
                if (initialDrainCts != null)
                {
                    try
                    {
                        initialDrainCts.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
                if (spillTask != null)
                {
                    await spillTask.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default);
                }
                spillCts?.Dispose();

                // Only snapshot and reap _drainTask AFTER spillTask has exited so no new drainer can be spawned.
                CancellationTokenSource? drainCts;
                Task? drainTask;
                lock (_lifecycleLock)
                {
                    drainCts = _drainCts;
                    drainTask = _drainTask;
                    _drainCts = null;
                    _drainTask = null;
                }
                if (drainCts != null)
                {
                    try
                    {
                        drainCts.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
                if (drainTask != null)
                {
                    await drainTask.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default);
                }
                drainCts?.Dispose();

                try
                {
                    DisposeAccumulated();
                }
                finally
                {
                    var beps = Interlocked.Exchange(ref _beps, null);
                    if (beps != null)
                    {
                        await beps.DisposeAsync();
                    }
                }
            }
            finally
            {
                ResetEscalationState();
                lock (_lifecycleLock)
                {
                    if (!_disposed)
                    {
                        _aborting = false;
                    }
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            lock (_lifecycleLock)
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                _aborting = true;
            }
            try
            {
                await AbortAsync();
            }
            finally
            {
                if (_upperHost != null && ReferenceEquals(_upperHost.UpperLevelGuard, _upperLock))
                {
                    _upperHost.UpperLevelGuard = null;
                }
                _upperHost = null;
                _upperLock = null;
                _secLock?.Dispose();
                _secLock = null;
            }
        }
    }
}
