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

using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Operators.Write.Column
{
    public abstract partial class ColumnGroupedWriteOperator : EgressVertex<StreamEventBatch>
    {
        private readonly ExecutionMode m_executionMode;
        private readonly WriteRelation m_writeRelation;
        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? m_tree;
        // Keys changed since the last send, key columns only
        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? m_modified;
        private IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? _modifiedInserter;
        private IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? _stagedModifiedInserter;
        private ColumnRowReference[] _modifiedKeys = [];
        private int[] _modifiedMarks = [];
        private int[] _modifiedTags = [];
        // A view of a batch's key columns, filled per write
        private IColumn[] _keyColumns = [];
        private EventBatchData? _keyBatch;
        // One page's changed keys, looked up together
        private ColumnRowReference[] _lookupKeys = [];
        private int[] _lookupSorted = [];
        // Keys searched at a time, each may hold a leaf
        private const int LookupSlice = 256;

        /// <summary>
        /// Tree used to store the existing data in the destination, it will be used to compare the existing data with the new data and create delete operations
        /// for those keys that does not exist in the new data.
        /// </summary>
        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? m_existingData;
        private bool m_hasModified;
        private readonly ChangedKeyCheckpoint m_modifiedCheckpoint = new ChangedKeyCheckpoint();
        // The output tree is written a batch at a time
        private IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? _treeInserter;
        private IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? _stagedTreeInserter;
        private MergeJoinInsertComparer? _treeInsertComparer;
        // One for the operator: the tree accepts it once
        private WriteTreeBulkSearchComparer? _treeBulkSearchComparer;
        private BatchSorter? _treeSorter;
        private IColumn[] _treeSortColumns = [];
        private ColumnRowReference[] _batchKeys = [];
        private int[] _batchWeights = [];
        private int[] _batchSorted = [];
        private int[] _batchTags = [];
        private Watermark? m_latestWatermark;
        private WriteTreeSearchComparer? m_writeTreeSearchComparer;
        private IObjectState<bool>? m_hasSentInitialData;
        private ExistingRowComparer? m_existingRowComparer;
        private IReadOnlyList<int>? m_primaryKeyColumns;
        private readonly IColumn[] _deleteBatchColumns;
        private readonly EventBatchData _deleteEventBatch;
        private bool m_hasExistingData;
        // Columns the output tree stores, fewer with a fetch
        private int _treeColumnCount;

        private const string BackgroundSendDoneTrigger = "__column_write_background_send_done";
        private Task? m_backgroundSend;
        private bool m_hasDeferredWatermark;
        private bool m_hasRowsSinceWatermark;

        internal const string DisableStagedTreeSwitchName = "FlowtideDotNet.DisableColumnGroupedWriteStagedTree";

        internal static readonly StagedTreeDefaults StagedDefaults = new StagedTreeDefaults(DisableStagedTreeSwitchName);

        internal static bool StagedTreeBuffering
        {
            get => StagedDefaults.Buffering;
            set => StagedDefaults.Buffering = value;
        }

        internal static long StagedTreeMaxBytes
        {
            get => StagedDefaults.MaxBytes;
            set => StagedDefaults.MaxBytes = value;
        }

        internal static long StagedTreeMinSwapBytes
        {
            get => StagedDefaults.MinSwapBytes;
            set => StagedDefaults.MinSwapBytes = value;
        }

        internal static int StagedTreeDrainPages
        {
            get => StagedDefaults.DrainPages;
            set => StagedDefaults.DrainPages = value;
        }

        private readonly TaskScheduler _stagedTaskScheduler;
        private StagedTreeCoordinator? _stagedCoordinator;
        private int _stagedCoordinatorColumnCount;
        private List<int>? _stagedCoordinatorKeyColumns;
        private bool _stagedCoordinatorSupported;
        private bool _currentBatchPreSorted;
        private long _preSortedSkipCount;
        private bool _stagingFaulted;
        private bool _primaryTrackWasBuffering;
        private bool _primaryTrackHitByteCeiling;
        private long _primaryTrackMissesBefore;

        private bool? _stagedTreeBufferingOverride;
        private bool? _stageEveryBatchOverride;
        private bool? _deferEveryBatchOverride;
        private long? _stagedTreeMaxBytesOverride;
        private long? _stagedTreeMinSwapBytesOverride;
        private int? _stagedTreeDrainPagesOverride;
        private Action? _waitDrainChannelHookForTests;
        private Action<int>? _stagedDrainChunkHookForTests;

        internal bool? StagedTreeBufferingOverride
        {
            get => _stagedTreeBufferingOverride;
            set
            {
                _stagedTreeBufferingOverride = value;
                if (_stagedCoordinator != null)
                {
                    _stagedCoordinator.StagedTreeBufferingOverride = value;
                }
            }
        }

        internal bool StageEveryBatchForTests
        {
            get => _stageEveryBatchOverride ?? false;
            set
            {
                _stageEveryBatchOverride = value;
                if (_stagedCoordinator != null)
                {
                    _stagedCoordinator.StageEveryBatchOverride = value;
                }
            }
        }

        internal bool DeferEveryBatchForTests
        {
            get => _deferEveryBatchOverride ?? false;
            set
            {
                _deferEveryBatchOverride = value;
                if (_stagedCoordinator != null)
                {
                    _stagedCoordinator.DeferEveryBatchOverride = value;
                }
            }
        }

        internal long? StagedTreeMaxBytesOverride
        {
            get => _stagedTreeMaxBytesOverride;
            set
            {
                _stagedTreeMaxBytesOverride = value;
                if (_stagedCoordinator != null)
                {
                    _stagedCoordinator.StagedTreeMaxBytesOverride = value;
                }
            }
        }

        internal long? StagedTreeMinSwapBytesOverride
        {
            get => _stagedTreeMinSwapBytesOverride;
            set
            {
                _stagedTreeMinSwapBytesOverride = value;
                if (_stagedCoordinator != null)
                {
                    _stagedCoordinator.StagedTreeMinSwapBytesOverride = value;
                }
            }
        }

        internal int? StagedTreeDrainPagesOverride
        {
            get => _stagedTreeDrainPagesOverride;
            set
            {
                _stagedTreeDrainPagesOverride = value;
                if (_stagedCoordinator != null)
                {
                    _stagedCoordinator.StagedTreeDrainPagesOverride = value;
                }
            }
        }

        internal StagedTreeDefaults CoordinatorDefaultsForTests => _stagedCoordinator?.Defaults ?? StagedDefaults;

        internal bool IsStagedSupportedForTests => _stagedCoordinatorSupported;

        internal long PreSortedSkipCountForTests => Volatile.Read(ref _preSortedSkipCount);

        internal long StagedSwapsCount => _stagedCoordinator?.StagedSwapsCount ?? 0;

        internal long StagedDirectFallbacksCountForTests => _stagedCoordinator?.StagedDirectFallbacksCountForTests ?? 0;

        internal long StagedBufferedBytesForTests => _stagedCoordinator?.TotalBufferedBytesForTests ?? 0;

        internal long StagedBucketCountForTests => _stagedCoordinator?.TotalBucketCountForTests ?? 0;

        internal long FinishStagedDrainEntriesForTests => _stagedCoordinator?.FinishStagedDrainEntriesForTests ?? 0;

        internal bool IsAbortedForTests => _stagingFaulted || (_stagedCoordinator?.IsAbortedForTests ?? false);

        internal bool IsBufferingForTests => _stagedCoordinator?.IsBuffering(0) ?? false;

        internal bool IsStagedActiveForTests => _stagedCoordinator?.IsStagedActive(0) ?? false;

        internal bool ShouldEscalateForTests => _stagedCoordinator?.ShouldEscalate(0) ?? false;

        internal bool IsStagedDrainingForTests => _stagedCoordinator?.IsStagedDraining(0) ?? false;

        internal bool HasDeferredRows => _stagedCoordinator?.HasDeferredRows ?? false;

        internal long DeferredRowsForTests => _stagedCoordinator?.DeferredRowsForTests ?? 0;

        internal long PrimaryCacheMissesForTests => m_tree?.CacheMisses ?? 0;

        internal bool? UpperLevelLockingForTests;

        internal long StagedUpperLockRoutesForTests => _stagedCoordinator?.UpperLockRouteCountForTests ?? 0;

        internal long StagedRootFlushL1WaitsForTests => _stagedCoordinator?.RootFlushL1WaitCountForTests ?? 0;

        internal long StagedUpperLockWritesForTests => _stagedCoordinator?.UpperLevelLockForTests(0)?.WriteAcquisitions ?? 0;

        internal Action? WaitDrainChannelHookForTests
        {
            get => _waitDrainChannelHookForTests;
            set
            {
                _waitDrainChannelHookForTests = value;
                if (_stagedCoordinator != null)
                {
                    _stagedCoordinator.WaitDrainChannelHookForTests = value;
                }
            }
        }

        internal Action<int>? StagedDrainChunkHookForTests
        {
            get => _stagedDrainChunkHookForTests;
            set
            {
                _stagedDrainChunkHookForTests = value;
                if (_stagedCoordinator != null)
                {
                    _stagedCoordinator.StagedDrainChunkHookForTests = value;
                }
            }
        }

        public ColumnGroupedWriteOperator(ExecutionMode executionMode, WriteRelation writeRelation, ExecutionDataflowBlockOptions executionDataflowBlockOptions) : base(executionDataflowBlockOptions)
        {
            this.m_executionMode = executionMode;
            this.m_writeRelation = writeRelation;
            _treeColumnCount = writeRelation.OutputLength;
            _stagedTaskScheduler = executionDataflowBlockOptions.TaskScheduler;
            
            // Create the event batch used for delete, this is used to give the user the same amount of columns
            // if it is an upsert or a delete
            _deleteBatchColumns = new IColumn[writeRelation.OutputLength];
            for (int i = 0; i < _deleteBatchColumns.Length; i++)
            {
                _deleteBatchColumns[i] = AlwaysNullColumn.Instance;
            }
            _deleteEventBatch = new EventBatchData(_deleteBatchColumns);
        }

        protected virtual bool FetchExistingData => false;

        /// <summary>
        /// Sink hands sends to <see cref="SendInBackground"/>.
        /// </summary>
        protected virtual bool UsesBackgroundSend => false;

        public IReadOnlyList<int> PrimaryKeyColumns => m_primaryKeyColumns ?? throw new InvalidOperationException("Must be called after initialize and restore");

        protected ExistingRowComparer ExistingRowComparer => m_existingRowComparer ?? throw new InvalidOperationException("ExistingRowComparer not yet initialized");

        public override Task Compact()
        {
            return Task.CompletedTask;
        }

        public override Task DeleteAsync()
        {
            return Task.CompletedTask;
        }

        protected abstract ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns();

        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            await DrainBackgroundSendFromLastRun();
            if (_stagedCoordinator != null)
            {
                await _stagedCoordinator.DisposeAsync();
            }
            _stagingFaulted = false;
            m_hasSentInitialData = await stateManagerClient.GetOrCreateObjectStateAsync<bool>("initialDataSent");

            m_primaryKeyColumns = await GetPrimaryKeyColumns();
            var treeKeyColumns = TreeKeyColumns(m_primaryKeyColumns);
            _treeKeyColumns = treeKeyColumns;
            _treeBulkSearchComparer = null;
            await CheckTreeLayout(stateManagerClient);
            CreateFetchers();

            m_tree = await stateManagerClient.GetOrCreateTree("output",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
                {
                    Comparer = _treeInsertComparer = new MergeJoinInsertComparer(treeKeyColumns, _treeColumnCount),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(MemoryAllocator),
                    // Its own serializer: it may hold the tree's separator layout
                    KeySerializer = new ColumnSeparatorStoreSerializer(_treeColumnCount, MemoryAllocator),
                    SeparatorEligible = true,
                    MemoryAllocator = MemoryAllocator,
                    UseByteBasedPageSizes = true
                });

            _treeInserter = m_tree.CreateBulkInserter();
            _stagedTreeInserter = null;
            _treeSorter = new BatchSorter(_treeInsertComparer.ColumnOrder.Count);
            _treeSortColumns = new IColumn[_treeInsertComparer.ColumnOrder.Count];

            m_modified = await stateManagerClient.GetOrCreateTree("temporary",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
                {
                    Comparer = new ColumnComparer(treeKeyColumns.Count),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(MemoryAllocator),
                    KeySerializer = new ColumnStoreSerializer(treeKeyColumns.Count, MemoryAllocator),
                    MemoryAllocator = MemoryAllocator,
                    UseByteBasedPageSizes = true
                });
            _modifiedInserter = m_modified.CreateBulkInserter();
            _stagedModifiedInserter = null;
            _keyColumns = new IColumn[treeKeyColumns.Count];
            Array.Fill<IColumn>(_keyColumns, AlwaysNullColumn.Instance);
            _keyBatch = new EventBatchData(_keyColumns);
            // Keys that waited for their watermark at the checkpoint still wait
            m_hasModified = await m_modifiedCheckpoint.Restore(m_modified, stateManagerClient, restoreTime);

            List<KeyValuePair<int, ReferenceSegment?>> referenceColumns = new List<KeyValuePair<int, ReferenceSegment?>>();
            for (int i = 0; i < m_primaryKeyColumns.Count; i++)
            {
                referenceColumns.Add(new KeyValuePair<int, ReferenceSegment?>(i, default));
            }
            m_writeTreeSearchComparer = new WriteTreeSearchComparer(treeKeyColumns.Select(x => new KeyValuePair<int, ReferenceSegment?>(x, default)).ToList(), referenceColumns);

            if (FetchExistingData && !m_hasSentInitialData.Value)
            {
                m_existingRowComparer = new ExistingRowComparer(m_writeRelation.OutputLength);
                m_existingData = await stateManagerClient.GetOrCreateTree("existing",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
                {
                    Comparer = new WriteTreeInsertComparer(m_primaryKeyColumns.Select(x => new KeyValuePair<int, ReferenceSegment?>(x, default)).ToList(), m_writeRelation.OutputLength),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(MemoryAllocator),
                    KeySerializer = new ColumnStoreSerializer(m_writeRelation.OutputLength, MemoryAllocator),
                    MemoryAllocator = MemoryAllocator,
                    UseByteBasedPageSizes = true
                });
                await UpsertExistingData();
            }

            bool stagedSupported = _treeColumnCount > 0 && treeKeyColumns.Count > 0;
            if (_stagedCoordinator == null ||
                _stagedCoordinatorColumnCount != _treeColumnCount ||
                _stagedCoordinatorSupported != stagedSupported ||
                _stagedCoordinatorKeyColumns == null ||
                !_stagedCoordinatorKeyColumns.SequenceEqual(treeKeyColumns))
            {
                _stagedCoordinatorColumnCount = _treeColumnCount;
                _stagedCoordinatorKeyColumns = treeKeyColumns.ToList();
                _stagedCoordinatorSupported = stagedSupported;
                _stagedCoordinator = new StagedTreeCoordinator(
                    new[]
                    {
                        new StagedTreeInputSpec(_stagedCoordinatorKeyColumns, _treeColumnCount, "wrt_stg", keepZeroWeightTombstones: true)
                    },
                    StagedDefaults,
                    _stagedTaskScheduler,
                    ProcessDirectFromCoordinator,
                    ProcessPreSortedChunk,
                    AbandonStagedState,
                    stagedSupported: stagedSupported,
                    separateTier2Iterations: false);
                ApplyCoordinatorOverrides(_stagedCoordinator);
            }
            await _stagedCoordinator.InitializeOrRestore(stateManagerClient, MemoryAllocator, Metrics, CancellationToken);
            if (stagedSupported)
            {
                _stagedCoordinator.SetKeyRouter(0, m_tree as IBPlusTreeKeyRouter<ColumnRowReference>);
            }
        }

        private void ApplyCoordinatorOverrides(StagedTreeCoordinator coordinator)
        {
            coordinator.StagedTreeBufferingOverride = _stagedTreeBufferingOverride;
            coordinator.StageEveryBatchOverride = _stageEveryBatchOverride;
            coordinator.DeferEveryBatchOverride = _deferEveryBatchOverride;
            coordinator.StagedTreeMaxBytesOverride = _stagedTreeMaxBytesOverride;
            coordinator.StagedTreeMinSwapBytesOverride = _stagedTreeMinSwapBytesOverride;
            coordinator.StagedTreeDrainPagesOverride = _stagedTreeDrainPagesOverride;
            coordinator.WaitDrainChannelHookForTests = _waitDrainChannelHookForTests;
            coordinator.StagedDrainChunkHookForTests = _stagedDrainChunkHookForTests;
            coordinator.UpperLevelLockingOverride = UpperLevelLockingForTests;
        }

        private async Task UpsertExistingData()
        {
            Debug.Assert(m_existingData != null);
            await foreach (var batch in GetExistingData())
            {
                if (batch.Count > 0)
                {
                    m_hasExistingData = true;
                }
                for (int i = 0; i < batch.Count; i++)
                {
                    await m_existingData.Upsert(new ColumnRowReference() { referenceBatch = batch, RowIndex = i }, 1);
                }
                batch.Dispose();
            }
        }

        protected override async Task OnWatermark(Watermark watermark)
        {
            Debug.Assert(m_hasSentInitialData != null);
            m_latestWatermark = watermark;
            m_hasRowsSinceWatermark = false;
            bool shouldWait = !m_hasSentInitialData.Value && FetchExistingData && m_hasExistingData;
            if ((m_executionMode == ExecutionMode.OnWatermark && !shouldWait) ||
                (m_executionMode == ExecutionMode.Hybrid && m_hasSentInitialData.Value))
            {
                if (UsesBackgroundSend && !TryCompleteBackgroundSend())
                {
                    // Send in flight, next send includes this watermark
                    m_hasDeferredWatermark = true;
                    return;
                }
                await FlushAndResetStagedAsync();
                await SendData();
                return;
            }
            await base.OnWatermark(watermark);
        }

        /// <summary>
        /// Runs the network part of an upload off the operator loop.
        /// </summary>
        protected void SendInBackground(Task send)
        {
            Debug.Assert(UsesBackgroundSend);
            if (m_backgroundSend != null)
            {
                throw new InvalidOperationException("A background send is already running.");
            }
            m_backgroundSend = send;
            // Fire and forget, a full input queue must not block the send
            _ = send.ContinueWith(
                static (_, state) => ((ColumnGroupedWriteOperator)state!).QueueTrigger(new TriggerEvent(BackgroundSendDoneTrigger, null)),
                this,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        // False while a send runs, rethrows a failed send
        private bool TryCompleteBackgroundSend()
        {
            var send = m_backgroundSend;
            if (send == null)
            {
                return true;
            }
            if (!send.IsCompleted)
            {
                return false;
            }
            m_backgroundSend = null;
            send.GetAwaiter().GetResult();
            return true;
        }

        public override async ValueTask DisposeAsync()
        {
            try
            {
                if (_stagedCoordinator != null)
                {
                    await _stagedCoordinator.DisposeAsync();
                }
            }
            finally
            {
                try
                {
                    await DrainBackgroundSendFromLastRun();
                    DisposeFetchers();
                }
                finally
                {
                    await base.DisposeAsync();
                }
            }
        }

        // Old load lands before a restart sends newer rows
        private async Task DrainBackgroundSendFromLastRun()
        {
            var send = m_backgroundSend;
            m_backgroundSend = null;
            m_hasDeferredWatermark = false;
            m_hasRowsSinceWatermark = false;
            if (send == null)
            {
                return;
            }
            try
            {
                await send;
            }
            catch
            {
                // Run already torn down, rows replay from the checkpoint
            }
        }

        private async Task WaitForBackgroundSend()
        {
            var send = m_backgroundSend;
            if (send == null)
            {
                return;
            }
            m_backgroundSend = null;
            await send;
        }

        public override Task OnTrigger(string name, object? state)
        {
            if (name == BackgroundSendDoneTrigger)
            {
                return OnBackgroundSendDone();
            }
            return base.OnTrigger(name, state);
        }

        private async Task OnBackgroundSendDone()
        {
            // Only flush on a watermark boundary, newer rows wait for theirs
            if (TryCompleteBackgroundSend() && m_hasDeferredWatermark && !m_hasRowsSinceWatermark)
            {
                await FlushAndResetStagedAsync();
                await SendData();
            }
        }

        protected override async Task OnCheckpoint(long checkpointTime)
        {
            Debug.Assert(m_hasSentInitialData != null);
            Debug.Assert(m_tree != null);
            Debug.Assert(m_modified != null);
            if (UsesBackgroundSend)
            {
                await WaitForBackgroundSend();
            }
            ThrowIfStagingFaulted();
            await FlushAndResetStagedAsync();
            EnsureStagingNotFailed("ColumnGroupedWriteOperator has deferred data pending at checkpoint.");
            // Background senders flush everything pending before the checkpoint
            if (m_executionMode == ExecutionMode.OnCheckpoint || (!m_hasSentInitialData.Value) || (UsesBackgroundSend && m_hasModified))
            {
                await SendData();
            }
            if (UsesBackgroundSend)
            {
                await WaitForBackgroundSend();
            }
            Checkpoint(checkpointTime);
            await CommitTreeLayout();
            await m_hasSentInitialData.Commit();
            await m_tree.Commit();
            await m_modifiedCheckpoint.Commit(m_modified, m_hasModified, CurrentCheckpointId);
        }

        protected abstract void Checkpoint(long checkpointTime);

        private async IAsyncEnumerable<ColumnWriteOperation> GetChangedRows()
        {
            Debug.Assert(m_modified != null);
            Debug.Assert(m_tree != null);
            Debug.Assert(m_writeTreeSearchComparer != null);
            Debug.Assert(m_primaryKeyColumns != null);
            Debug.Assert(m_hasSentInitialData != null);

            if (_fetchRelation != null)
            {
                // The tree holds references, rows are fetched in chunks
                var rows = !m_hasSentInitialData.Value && FetchExistingData ? CalculateDeltaWithExistingDataFetched() : ResolveChangedKeys();
                await foreach (var row in rows)
                {
                    yield return row;
                }
            }
            else if (!m_hasSentInitialData.Value &&
                FetchExistingData)
            {
                await foreach (var row in CalculateDeltaWithExistingData())
                {
                    yield return row;
                }
            }
            else
            {
                using var modifiedIterator = m_modified.CreateIterator();
                await modifiedIterator.SeekFirst();
                // A page's changed keys are looked up leaf by leaf
                // One row a key is sent, its first
                using var searcher = m_tree.CreateFirstMatchBulkSearcher(_treeBulkSearchComparer ??= new WriteTreeBulkSearchComparer(_treeKeyColumns!));
                try
                {
                    await foreach (var page in modifiedIterator)
                    {
                        var keys = page.Keys._data;
                        int pageCount = keys.Count;
                        if (pageCount == 0)
                        {
                            // An empty tree still has its one empty page
                            continue;
                        }
                        if (_lookupKeys.Length < pageCount)
                        {
                            _lookupKeys = new ColumnRowReference[pageCount];
                            _lookupSorted = new int[pageCount];
                        }
                        for (int i = 0; i < pageCount; i++)
                        {
                            _lookupKeys[i] = new ColumnRowReference() { referenceBatch = keys, RowIndex = i };
                        }
                        for (int k = 0; k < m_primaryKeyColumns.Count; k++)
                        {
                            _deleteBatchColumns[m_primaryKeyColumns[k]] = keys.Columns[k];
                        }
                        // A slice at a time: the searcher holds its keys' leaves
                        for (int from = 0; from < pageCount; from += LookupSlice)
                        {
                            int slice = Math.Min(LookupSlice, pageCount - from);
                            for (int i = 0; i < slice; i++)
                            {
                                // The page holds its keys in order already
                                _lookupSorted[i] = from + i;
                            }
                            await searcher.Start(_lookupKeys, slice, _lookupSorted);
                            while (await searcher.MoveNextLeaf())
                            {
                                var leaf = searcher.CurrentLeaf;
                                var leafData = leaf.keys._data;
                                var results = searcher.CurrentResults;
                                for (int r = 0; r < results.Count; r++)
                                {
                                    var result = results[r];
                                    if (result.Found)
                                    {
                                        yield return new ColumnWriteOperation() { EventBatchData = leafData, Index = result.LowerBound, IsDeleted = false };
                                        continue;
                                    }
                                    if (result.ContinuesToNextLeaf)
                                    {
                                        // Past the leaf's end: answered in the next leaf
                                        continue;
                                    }
                                    // No row is left for the key
                                    yield return new ColumnWriteOperation() { EventBatchData = _deleteEventBatch, Index = result.KeyIndex, IsDeleted = true };
                                }
                            }
                        }
                    }
                }
                finally
                {
                    // No page of the changed keys is held after the send
                    Array.Clear(_lookupKeys);
                    Array.Fill<IColumn>(_deleteBatchColumns, AlwaysNullColumn.Instance);
                }
            }
        }

        private static async IAsyncEnumerable<ColumnRowReference> IteratePerRow(IBPlusTreeIterator<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> iterator)
        {
            await foreach (var page in iterator)
            {
                foreach (var kv in page)
                {
                    yield return kv.Key;
                }
            }
        }

        private async IAsyncEnumerable<ColumnWriteOperation> CalculateDeltaWithExistingData()
        {
            Debug.Assert(m_modified != null);
            Debug.Assert(m_existingData != null);
            Debug.Assert(m_existingRowComparer != null);
            Debug.Assert(m_primaryKeyColumns != null);
            Debug.Assert(m_tree != null);
            Debug.Assert(m_writeTreeSearchComparer != null);

            var primaryKeyComparer = new ModifiedKeyExistingComparer(m_primaryKeyColumns);

            using var treeIterator = m_modified.CreateIterator();
            using var existingIterator = m_existingData.CreateIterator();
            using var actualDataIterator = m_tree.CreateIterator();

            await treeIterator.SeekFirst();
            await existingIterator.SeekFirst();

            var tmpEnumerator = IteratePerRow(treeIterator).GetAsyncEnumerator();
            var persistentEnumerator = IteratePerRow(existingIterator).GetAsyncEnumerator();

            var hasNew = await tmpEnumerator.MoveNextAsync();
            if (hasNew)
            {
                await actualDataIterator.Seek(new ColumnRowReference() { referenceBatch = tmpEnumerator.Current.referenceBatch, RowIndex = tmpEnumerator.Current.RowIndex }, m_writeTreeSearchComparer);
            }
            
            var hasOld = await persistentEnumerator.MoveNextAsync();

            // Calculate delta between modified and existing data (insertions, updates, deletions)
            while (hasNew || hasOld)
            {
                int comparison = hasNew && hasOld ? primaryKeyComparer.CompareTo(tmpEnumerator.Current, persistentEnumerator.Current) : 0;

                // If there is no more old data, then we are done
                if ((!hasOld) || (hasNew && comparison < 0))
                {

                    // Check that a match was made
                    if (!m_writeTreeSearchComparer.noMatch)
                    {
                        yield return new ColumnWriteOperation()
                        {
                            // This is never null if there is a match
                            EventBatchData = m_writeTreeSearchComparer.CurrentContainer!.Data,
                            Index = m_writeTreeSearchComparer.start,
                            IsDeleted = false
                        };
                    }
                    // If no match was found, the row was modified but then deleted in a later event, so it does no longer exist
                    hasNew = await tmpEnumerator.MoveNextAsync();
                    if (hasNew)
                    {
                        await actualDataIterator.Seek(new ColumnRowReference() { referenceBatch = tmpEnumerator.Current.referenceBatch, RowIndex = tmpEnumerator.Current.RowIndex }, m_writeTreeSearchComparer);
                    }
                }
                else if (!hasNew || comparison > 0)
                {
                    for (int i = 0; i < m_primaryKeyColumns.Count; i++)
                    {
                        _deleteBatchColumns[m_primaryKeyColumns[i]] = persistentEnumerator.Current.referenceBatch.Columns[m_primaryKeyColumns[i]];
                    }
                    yield return new ColumnWriteOperation()
                    {
                        EventBatchData = _deleteEventBatch,
                        Index = persistentEnumerator.Current.RowIndex,
                        IsDeleted = true
                    };
                    hasOld = await persistentEnumerator.MoveNextAsync();
                }
                else
                {
                    if (!m_writeTreeSearchComparer.noMatch)
                    {
                        comparison = m_existingRowComparer.CompareTo(
                            new ColumnRowReference()
                            {
                                // This is never null if there is a match
                                referenceBatch = m_writeTreeSearchComparer.CurrentContainer!.Data,
                                RowIndex = m_writeTreeSearchComparer.start
                            },
                            persistentEnumerator.Current);

                        if (comparison != 0)
                        {
                            yield return new ColumnWriteOperation()
                            {
                                // This is never null if there is a match
                                EventBatchData = m_writeTreeSearchComparer.CurrentContainer!.Data,
                                Index = m_writeTreeSearchComparer.start,
                                IsDeleted = false
                            };
                        }
                    }

                    hasNew = await tmpEnumerator.MoveNextAsync();
                    hasOld = await persistentEnumerator.MoveNextAsync();
                    

                    if (hasNew)
                    {
                        await actualDataIterator.Seek(new ColumnRowReference() { referenceBatch = tmpEnumerator.Current.referenceBatch, RowIndex = tmpEnumerator.Current.RowIndex }, m_writeTreeSearchComparer);
                    }
                }
            }
            await m_existingData.Clear();
        }

        protected virtual IAsyncEnumerable<EventBatchData> GetExistingData()
        {
            return new EmptyAsyncEnumerable<EventBatchData>();
        }

        protected ValueTask<TResult> ReadExistingDataRow<TState, TResult>(
            ColumnRowReference e,
            TState state,
            Func<TState, bool, ColumnRowReference, TResult> reader)
        {
            Debug.Assert(m_hasSentInitialData != null);
            if (m_existingData != null && !m_hasSentInitialData.Value && FetchExistingData)
            {
                return m_existingData.ReadKey(in e, state, reader);
            }
            return ValueTask.FromResult(reader(state, false, default));
        }

        private async Task SendData()
        {
            Debug.Assert(m_modified != null);
            Debug.Assert(m_hasSentInitialData != null);
            ThrowIfStagingFaulted();
            await FlushStagedAllAsync();
            EnsureStagingNotFailed("ColumnGroupedWriteOperator has deferred data pending before send.");
            m_hasDeferredWatermark = false;
            if (m_hasModified || !m_hasSentInitialData.Value)
            {
                var watermark = m_latestWatermark;

                // If no watermark has been received yet, we create a default watermark to use for the upload.
                // This is important for the initial data upload, where we may not have received any watermarks yet.
                // This is required since GetExistingData might have fetched data, but current dataset has no rows, so no watermark
                if (watermark == null)
                {
                    watermark = new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty);
                }

                var changedRows = GetChangedRows();
                await UploadChanges(changedRows, watermark, !m_hasSentInitialData.Value, CancellationToken);
                await m_modified.Clear();
                m_hasModified = false;
            }
            if (!m_hasSentInitialData.Value)
            {
                await OnInitialDataSent();
                m_hasSentInitialData.Value = true;
            }
        }

        protected virtual Task OnInitialDataSent()
        {
            return Task.CompletedTask;
        }

        protected abstract Task UploadChanges(IAsyncEnumerable<ColumnWriteOperation> rows, Watermark watermark, bool isInitialData, CancellationToken cancellationToken);

        // Spans cannot live in an async method on every target
        private static void Sort(BatchSorter sorter, IColumn[] columns, int[] indices, int[] tags, int count)
        {
            var sorted = indices.AsSpan(0, count);
            var equal = tags.AsSpan(0, count);
            sorter.SortDataWithTags(columns, ref sorted, ref equal);
        }

        private static bool HasNonZeroWeight(FlowtideDotNet.Storage.DataStructures.PrimitiveList<int> weights, int count)
        {
            return weights.Span.Slice(0, count).IndexOfAnyExcept(0) >= 0;
        }

        private static bool HasAlwaysNullColumn(EventBatchData batch)
        {
            var columns = batch.Columns;
            for (int i = 0; i < columns.Count; i++)
            {
                var column = columns[i];
                if (column is AlwaysNullColumn || (column is ColumnWithOffset view && view.InnerColumn is AlwaysNullColumn))
                {
                    return true;
                }
            }
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool WillCoordinatorRoute(StagedTreeCoordinator coordinator)
        {
            return coordinator.IsBuffering(0)
                || coordinator.IsStagedActive(0)
                || coordinator.IsStagedDraining(0)
                || coordinator.HasDeferredRows
                || (coordinator.IsStagedEnabled && (_stageEveryBatchOverride ?? StagedDefaults.StageEveryBatch))
                || (_deferEveryBatchOverride ?? StagedDefaults.DeferEveryBatch);
        }

        private void ThrowIfStagingFaulted()
        {
            if (_stagingFaulted)
            {
                throw new InvalidOperationException("Staged operation failed before completion; operator must be restored before sending or checkpointing.");
            }
        }

        private void EnsureStagingNotFailed(string message)
        {
            ThrowIfStagingFaulted();
            _stagedCoordinator?.EnsureFlushedForCheckpoint(message);
        }

        private async Task DrainRoutedAsync(IAsyncEnumerable<StreamEventBatch> routed)
        {
            try
            {
                await foreach (var _ in routed)
                {
                }
            }
            catch
            {
                _stagingFaulted = true;
                throw;
            }
        }

        private async Task DrainRoutedWithCancellationAsync(IAsyncEnumerable<StreamEventBatch> routed)
        {
            try
            {
                CancellationToken.ThrowIfCancellationRequested();
                await foreach (var _ in routed)
                {
                    CancellationToken.ThrowIfCancellationRequested();
                }
                CancellationToken.ThrowIfCancellationRequested();
            }
            catch
            {
                _stagingFaulted = true;
                throw;
            }
        }

        private Task FlushAndResetStagedAsync()
        {
            var coordinator = _stagedCoordinator;
            if (coordinator == null)
            {
                return Task.CompletedTask;
            }
            var flush = coordinator.OnWatermark();
            if (ReferenceEquals(flush, EmptyAsyncEnumerable<StreamEventBatch>.Instance))
            {
                return Task.CompletedTask;
            }
            return DrainRoutedWithCancellationAsync(flush);
        }

        private Task FlushStagedAllAsync()
        {
            var coordinator = _stagedCoordinator;
            if (coordinator == null)
            {
                return Task.CompletedTask;
            }
            var flush = coordinator.FlushAll();
            if (ReferenceEquals(flush, EmptyAsyncEnumerable<StreamEventBatch>.Instance))
            {
                return Task.CompletedTask;
            }
            return DrainRoutedWithCancellationAsync(flush);
        }

        private async IAsyncEnumerable<StreamEventBatch> ProcessDirectFromCoordinator(int targetId, StreamEventBatch msg, long time)
        {
            await ProcessBatchAsync(msg, time);
            yield break;
        }

        private async Task ProcessPreSortedChunk(int targetId, EventBatchWeighted chunk, StagedDrainWriter writer)
        {
            if (chunk.Weights.Count == 0)
            {
                return;
            }
            _currentBatchPreSorted = true;
            var savedInserter = _treeInserter;
            var savedModifiedInserter = _modifiedInserter;
            if (savedInserter is IBPlusTreePrefetchBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> prefetchTree)
            {
                _treeInserter = _stagedTreeInserter ??= prefetchTree.CreateLeafPrefetchWrapper();
            }
            if (savedModifiedInserter is IBPlusTreePrefetchBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> prefetchModified)
            {
                _modifiedInserter = _stagedModifiedInserter ??= prefetchModified.CreateLeafPrefetchWrapper();
            }
            try
            {
                await ProcessBatchAsync(new StreamEventBatch(chunk), 0, nullsMaterialized: true);
            }
            finally
            {
                _treeInserter = savedInserter;
                _modifiedInserter = savedModifiedInserter;
                _currentBatchPreSorted = false;
            }
        }

        private void BeginPrimaryBatch()
        {
            var coordinator = _stagedCoordinator;
            if (!_currentBatchPreSorted && coordinator != null && coordinator.IsStagedEnabled)
            {
                _primaryTrackWasBuffering = coordinator.IsBuffering(0);
                _primaryTrackHitByteCeiling = coordinator.TakeNextFlushHitByteCeiling(0);
                _primaryTrackMissesBefore = _primaryTrackWasBuffering ? m_tree!.CacheMisses : 0;
            }
            else
            {
                _primaryTrackWasBuffering = false;
                _primaryTrackHitByteCeiling = false;
                _primaryTrackMissesBefore = 0;
            }
        }

        private void EndPrimaryBatch(int rowCount, int leafHits, long treeMissesAfter)
        {
            var coordinator = _stagedCoordinator;
            if (_currentBatchPreSorted || coordinator == null || !coordinator.IsStagedEnabled)
            {
                return;
            }
            long missesDelta = _primaryTrackWasBuffering
                ? treeMissesAfter - _primaryTrackMissesBefore
                : 0;
            coordinator.RecordPrimaryBatch(0, rowCount, leafHits, missesDelta, _primaryTrackWasBuffering, _primaryTrackHitByteCeiling);
        }

        private void AbandonStagedState()
        {
            _currentBatchPreSorted = false;
            if (_batchKeys.Length > 0)
            {
                Array.Clear(_batchKeys);
            }
            if (_modifiedKeys.Length > 0)
            {
                Array.Clear(_modifiedKeys);
            }
            if (_treeSortColumns.Length > 0)
            {
                Array.Fill<IColumn>(_treeSortColumns, AlwaysNullColumn.Instance);
            }
            if (_keyColumns.Length > 0)
            {
                Array.Fill<IColumn>(_keyColumns, AlwaysNullColumn.Instance);
            }
        }

        protected override Task OnRecieve(StreamEventBatch msg, long time)
        {
            Debug.Assert(m_tree != null);
            Debug.Assert(m_modified != null);

            var received = msg.Data.EventBatchData;
            if (_fetchRelation == null)
            {
                RowRefGuard.ThrowIfPresent(received, this);
            }
            var weights = msg.Data.Weights;
            int count = weights.Count;
            if (count == 0 || !HasNonZeroWeight(weights, count))
            {
                return Task.CompletedTask;
            }
            m_hasRowsSinceWatermark = true;
            var coordinator = _stagedCoordinator;
            if (coordinator != null && WillCoordinatorRoute(coordinator))
            {
                if (HasAlwaysNullColumn(received))
                {
                    return OnRecieveWithMaterializedNullsAsync(coordinator, msg, time);
                }
                if (coordinator.TryRoute(0, msg, time, out var routed))
                {
                    return DrainRoutedAsync(routed);
                }
            }
            return ProcessBatchAsync(msg, time);
        }

        private async Task OnRecieveWithMaterializedNullsAsync(StagedTreeCoordinator coordinator, StreamEventBatch msg, long time)
        {
            var weights = msg.Data.Weights;
            int count = weights.Count;
            var owned = RowStoreHost.WithoutAlwaysNullColumns(msg.Data.EventBatchData, count, MemoryAllocator, out var batch);
            Debug.Assert(owned != null);
            for (int i = 0; i < owned.Count; i++)
            {
                owned[i].Rent(1);
            }
            try
            {
                var materialized = new StreamEventBatch(new EventBatchWeighted(weights, msg.Data.Iterations, batch));
                if (coordinator.TryRoute(0, materialized, time, out var routed))
                {
                    await DrainRoutedAsync(routed);
                    return;
                }
                await ProcessBatchAsync(materialized, time, nullsMaterialized: true);
            }
            finally
            {
                for (int i = 0; i < owned.Count; i++)
                {
                    owned[i].Return();
                }
            }
        }

        private async Task ProcessBatchAsync(StreamEventBatch msg, long time, bool nullsMaterialized = false)
        {
            Debug.Assert(m_tree != null);
            Debug.Assert(m_modified != null);

            var received = msg.Data.EventBatchData;
            var weights = msg.Data.Weights;
            int count = weights.Count;
            if (count == 0)
            {
                return;
            }
            if (_batchKeys.Length < count)
            {
                _batchKeys = new ColumnRowReference[count];
                _batchWeights = new int[count];
                _batchSorted = new int[count];
                _batchTags = new int[count];
                _modifiedKeys = new ColumnRowReference[count];
                _modifiedMarks = new int[count];
                _modifiedTags = new int[count];
            }
            bool preSorted = _currentBatchPreSorted;
            int treeActive;
            int modifiedActive;
            if (preSorted)
            {
                // Weight-0 tombstones represent rows that cancelled in StagedTree: skip m_tree but still mark m_modified
                treeActive = 0;
                for (int i = 0; i < count; i++)
                {
                    if (weights[i] != 0)
                    {
                        _batchSorted[treeActive] = i;
                        _batchTags[treeActive] = treeActive;
                        treeActive++;
                    }
                }
                modifiedActive = count;
            }
            else
            {
                // Rows without weight change nothing and are left out
                treeActive = 0;
                for (int i = 0; i < count; i++)
                {
                    if (weights[i] != 0)
                    {
                        _batchSorted[treeActive++] = i;
                    }
                }
                if (treeActive == 0)
                {
                    return;
                }
                modifiedActive = treeActive;
            }
            m_hasModified = true;
            // A column of only nulls gets real rows to insert
            var owned = (preSorted || nullsMaterialized) ? null : RowStoreHost.WithoutAlwaysNullColumns(received, count, MemoryAllocator, out received);
            var batch = received;
            try
            {
                for (int i = 0; i < count; i++)
                {
                    // The inserter wants every row, its index is its key
                    _batchKeys[i] = new ColumnRowReference() { referenceBatch = batch, RowIndex = i };
                    _batchWeights[i] = weights[i];
                }
                if (preSorted)
                {
                    Interlocked.Increment(ref _preSortedSkipCount);
#if DEBUG
                    for (int i = 1; i < count; i++)
                    {
                        var prev = _batchKeys[i - 1];
                        var curr = _batchKeys[i];
                        Debug.Assert(_treeInsertComparer!.CompareTo(in prev, in curr) < 0,
                            "Pre-sorted staged chunk violated strict ascending output tree order.");
                    }
#endif
                }
                else
                {
                    for (int i = 0; i < _treeSortColumns.Length; i++)
                    {
                        _treeSortColumns[i] = batch.Columns[_treeInsertComparer!.Order[i]];
                    }
                    Sort(_treeSorter!, _treeSortColumns, _batchSorted, _batchTags, treeActive);
                }
                BeginPrimaryBatch();
                int treeLeafHits = 0;
                long treeMissesAfter = 0;
                if (treeActive > 0)
                {
                    await _treeInserter!.ApplyBatch(_batchKeys, _batchWeights, treeActive, _batchSorted, _batchTags, new WriteWeightMutator(_treeColumnCount), batch.GetByteSize() + treeActive * sizeof(int));
                    treeLeafHits = _treeInserter.LeafHitCount;
                    treeMissesAfter = (_primaryTrackWasBuffering && _stagedCoordinator != null && _stagedCoordinator.IsStagedEnabled)
                        ? m_tree.CacheMisses
                        : 0;
                }

                // The changed keys, as a view of the key columns alone
                for (int i = 0; i < _keyColumns.Length; i++)
                {
                    _keyColumns[i] = batch.Columns[_treeKeyColumns![i]];
                }
                for (int i = 0; i < count; i++)
                {
                    _modifiedKeys[i] = new ColumnRowReference() { referenceBatch = _keyBatch!, RowIndex = i };
                    _modifiedMarks[i] = 1;
                }
                if (preSorted && treeActive < count)
                {
                    // Restore full pre-sorted index order so weight-0 tombstones also mark m_modified
                    for (int i = 0; i < count; i++)
                    {
                        _batchSorted[i] = i;
                    }
                }
                // The rows are in key order already, equal keys lie together
                KeyTags(_keyColumns, _batchSorted, _modifiedTags, modifiedActive);
                await _modifiedInserter!.ApplyBatch(_modifiedKeys, _modifiedMarks, modifiedActive, _batchSorted, _modifiedTags, new ChangedKeyMutator(_keyColumns.Length), _keyBatch!.GetByteSize() + modifiedActive * sizeof(int));
                EndPrimaryBatch(treeActive, treeLeafHits, treeMissesAfter);
            }
            finally
            {
                // Nothing of the batch is held once it is returned
                Array.Clear(_batchKeys, 0, count);
                Array.Clear(_modifiedKeys, 0, count);
                Array.Fill<IColumn>(_treeSortColumns, AlwaysNullColumn.Instance);
                Array.Fill<IColumn>(_keyColumns, AlwaysNullColumn.Instance);
                if (owned != null)
                {
                    for (int i = 0; i < owned.Count; i++)
                    {
                        owned[i].Dispose();
                    }
                }
            }
        }

        // One tag for each run of rows with the same key
        private static void KeyTags(IColumn[] keyColumns, int[] sorted, int[] tags, int count)
        {
            int tag = 0;
            tags[0] = 0;
            for (int i = 1; i < count; i++)
            {
                for (int c = 0; c < keyColumns.Length; c++)
                {
                    if (keyColumns[c].CompareTo(keyColumns[c], sorted[i - 1], sorted[i]) != 0)
                    {
                        tag++;
                        break;
                    }
                }
                tags[i] = tag;
            }
        }
    }
}
