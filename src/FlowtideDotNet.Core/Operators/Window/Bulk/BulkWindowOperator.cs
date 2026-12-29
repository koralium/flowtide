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
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Columnar.Functions.WindowFunctions.Bulk;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Aggregate.Bulk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Operators.Window.Bulk
{
    /// <summary>
    /// Writes batches in bulk and recomputes only the rows a change can affect.
    /// </summary>
    internal class BulkWindowOperator : UnaryVertex<StreamEventBatch>
    {
        private const int OutputBatchSize = 100;

        /// <summary>
        /// Rows per apply chunk, bounds retraction memory per batch.
        /// </summary>
        private const int ReceiveChunkSize = 2048;

        private readonly ConsistentPartitionWindowRelation _relation;
        private readonly IFunctionsRegister _functionsRegister;
        private readonly IBulkWindowFunction[] _functions;
        private readonly List<int> _emitList;

        private List<int> _partitionColumns;
        private List<int> _otherColumns;
        private List<Action<EventBatchData, int, ColumnStore.Column>> _partitionCalculateExpressions;
        private readonly Func<EventBatchData, int, EventBatchData, int, int>? _orderCompareFunction;

        private readonly int _inputColumnCount;
        private readonly int _totalKeyColumns;
        private readonly int _totalStateColumns;
        private readonly int[] _auxiliaryStartIndices;
        private readonly long _maxAffectedRowsBefore;
        private readonly int[] _emitRequiredFunctions;

        private IBPlusTree<ColumnRowReference, BulkWindowValue, ColumnKeyStorageContainer, BulkWindowValueContainer>? _persistentTree;
        private IBPlusTreeBulkInserter<ColumnRowReference, BulkWindowValue, ColumnKeyStorageContainer, BulkWindowValueContainer>? _persistentBulkInserter;
        private IBPlusTreeBulkInserter<ColumnRowReference, BulkWindowValue, ColumnKeyStorageContainer, BulkWindowValueContainer>? _stagedPersistentBulkInserter;
        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? _temporaryTree;
        private IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? _temporaryBulkInserter;
        private IBPlusTreeIterator<ColumnRowReference, BulkWindowValue, ColumnKeyStorageContainer, BulkWindowValueContainer>? _scanIterator;
        private IObjectState<bool>? _hasSentInitialData;
        private IObjectState<string>? _stateLayout;

        private BulkWindowEmitter? _emitter;
        private BulkWindowSeedReader? _seedReader;
        private BulkWindowBackwardPartitionReader? _backwardReader;
        private BulkWindowInsertComparer? _markerComparer;
        private BulkWindowPartitionComparer? _partitionRangeComparer;
        private BulkWindowPartitionComparer? _partitionSeekComparer;
        private BulkWindowRowContext? _rowContext;

        private DataValueContainer[] _resultContainers = Array.Empty<DataValueContainer>();
        private IDataValue[] _resultValues = Array.Empty<IDataValue>();
        private IDataValue[] _oldValueScratch = Array.Empty<IDataValue>();
        private IDataValue[] _mutatorScratch = Array.Empty<IDataValue>();
        private bool[] _rowValueStable = Array.Empty<bool>();

        // Changed rows grouped per partition for the scan.
        private ColumnStore.Column[]? _markerColumns;
        private EventBatchData? _markerBatch;
        private int _markerCount;

        // Partition values of the partition being scanned.
        private ColumnStore.Column[]? _partitionScratchColumns;
        private EventBatchData? _partitionScratchBatch;

        // Key of the row a scan starts at.
        private ColumnStore.Column[]? _scanStartColumns;
        private EventBatchData? _scanStartBatch;

        private ColumnRowReference[] _keyScratch = Array.Empty<ColumnRowReference>();
        private BulkWindowValue[] _valueScratch = Array.Empty<BulkWindowValue>();
        private int[] _tempValueScratch = Array.Empty<int>();
        private int[] _duplicateTagScratch = Array.Empty<int>();
        private int[] _chunkSortedIndices = Array.Empty<int>();
        private int[] _chunkTagScratch = Array.Empty<int>();

        // Radix sort layout, must match the tree comparer's order.
        private readonly ColumnStore.Sort.BatchSorter? _batchSorter;
        private readonly int[]? _sortLayoutColumns;
        private readonly ColumnStore.Sort.SortColumnDirection[]? _sortLayoutDirections;
        private readonly IColumn[]? _sortLayoutScratch;
        private int[] _sortIndicesScratch = Array.Empty<int>();

        private ICounter<long>? _eventsOutCounter;
        private ICounter<long>? _eventsInCounter;
        private bool _initialComputeSawData;

        internal const string DisableStagedTreeSwitchName = "FlowtideDotNet.DisableBulkWindowStagedTree";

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

        private readonly StagedTreeCoordinator _stagedCoordinator;
        private readonly bool _canUseStagedTree;
        private readonly bool _stagedMatchesTreeOrder;
        private bool _currentBatchPreSorted;
        private long _preSortedSkipCount;
        private bool _primaryTrackWasBuffering;
        private bool _primaryTrackHitByteCeiling;
        private long _primaryTrackMissesBefore;

        internal bool? StagedTreeBufferingOverride
        {
            get => _stagedCoordinator.StagedTreeBufferingOverride;
            set => _stagedCoordinator.StagedTreeBufferingOverride = value;
        }

        internal bool StageEveryBatchForTests
        {
            get => _stagedCoordinator.StageEveryBatchOverride ?? false;
            set => _stagedCoordinator.StageEveryBatchOverride = value;
        }

        internal bool DeferEveryBatchForTests
        {
            get => _stagedCoordinator.DeferEveryBatchOverride ?? false;
            set => _stagedCoordinator.DeferEveryBatchOverride = value;
        }

        internal long? StagedTreeMaxBytesOverride
        {
            get => _stagedCoordinator.StagedTreeMaxBytesOverride;
            set => _stagedCoordinator.StagedTreeMaxBytesOverride = value;
        }

        internal long? StagedTreeMinSwapBytesOverride
        {
            get => _stagedCoordinator.StagedTreeMinSwapBytesOverride;
            set => _stagedCoordinator.StagedTreeMinSwapBytesOverride = value;
        }

        internal int? StagedTreeDrainPagesOverride
        {
            get => _stagedCoordinator.StagedTreeDrainPagesOverride;
            set => _stagedCoordinator.StagedTreeDrainPagesOverride = value;
        }

        internal StagedTreeDefaults CoordinatorDefaultsForTests => _stagedCoordinator.Defaults;

        internal bool IsStagedSupportedForTests => _canUseStagedTree;

        internal bool StagedMatchesTreeOrderForTests => _stagedMatchesTreeOrder;

        internal long PreSortedSkipCountForTests => _preSortedSkipCount;

        internal long StagedSwapsCount => _stagedCoordinator.StagedSwapsCount;

        internal long L1LockContentionsForTests => _stagedCoordinator.L1LockContentionsForTests;

        internal long StagedChannelWaitReusesForTests => _stagedCoordinator.StagedChannelWaitReusesForTests;

        internal long FinishStagedDrainEntriesForTests => _stagedCoordinator.FinishStagedDrainEntriesForTests;

        internal long ChannelWritesBlockedForTests => _stagedCoordinator.ChannelWritesBlockedForTests;

        internal bool L1LockAvailableForTests => _stagedCoordinator.L1LockAvailableForTests;

        internal bool IsAbortedForTests => _stagedCoordinator.IsAbortedForTests;

        internal Task? DrainTaskForTests => _stagedCoordinator.GetDrainTaskForTests();

        internal bool IsBufferingForTests => _stagedCoordinator.IsBuffering(0);

        internal bool IsStagedActiveForTests => _stagedCoordinator.IsStagedActive(0);

        internal bool ShouldEscalateForTests => _stagedCoordinator.ShouldEscalate(0);

        internal bool IsStagedDrainingForTests => _stagedCoordinator.IsStagedDraining(0);

        internal bool HasDeferredRows => _stagedCoordinator.HasDeferredRows;

        internal long PrimaryCacheMissesForTests => _persistentTree?.CacheMisses ?? 0;

        internal Action? L1LockContendedHookForTests
        {
            get => _stagedCoordinator.L1LockContendedHookForTests;
            set => _stagedCoordinator.L1LockContendedHookForTests = value;
        }

        internal Action? WaitDrainChannelHookForTests
        {
            get => _stagedCoordinator.WaitDrainChannelHookForTests;
            set => _stagedCoordinator.WaitDrainChannelHookForTests = value;
        }

        internal Action? ChannelWriteBlockedHookForTests
        {
            get => _stagedCoordinator.ChannelWriteBlockedHookForTests;
            set => _stagedCoordinator.ChannelWriteBlockedHookForTests = value;
        }

        internal Action<int>? StagedDrainChunkHookForTests
        {
            get => _stagedCoordinator.StagedDrainChunkHookForTests;
            set => _stagedCoordinator.StagedDrainChunkHookForTests = value;
        }

        /// <summary>
        /// False when the relation has no window functions, or one has no bulk implementation.
        /// </summary>
        public static bool TryCreate(
            ConsistentPartitionWindowRelation relation,
            FunctionsRegister functionsRegister,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions,
            [NotNullWhen(true)] out BulkWindowOperator? bulkWindowOperator)
        {
            bulkWindowOperator = null;
            // Without a function the operator emits the stored rows again on every scan
            if (relation.WindowFunctions.Count == 0)
            {
                return false;
            }
            var functions = new IBulkWindowFunction[relation.WindowFunctions.Count];
            for (int i = 0; i < relation.WindowFunctions.Count; i++)
            {
                if (!functionsRegister.TryCreateBulkWindowFunction(relation.WindowFunctions[i], out var function))
                {
                    return false;
                }
                functions[i] = function;
            }
            bulkWindowOperator = new BulkWindowOperator(relation, functionsRegister, functions, executionDataflowBlockOptions);
            return true;
        }

        public BulkWindowOperator(
            ConsistentPartitionWindowRelation relation,
            IFunctionsRegister functionsRegister,
            IBulkWindowFunction[] functions,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions) : base(executionDataflowBlockOptions)
        {
            _relation = relation;
            _functionsRegister = functionsRegister;
            _functions = functions;
            _inputColumnCount = relation.Input.OutputLength;

            if (relation.OrderBy.Count > 0)
            {
                // Compiled comparer embeds one DataValueContainer and is serialized by StagedTreeCoordinator's _l1Lock and flush boundaries.
                _orderCompareFunction = SortFieldCompareCompiler.CreateComparerFunction(relation.OrderBy, functionsRegister);
            }
            CreatePartitionColumnExpressions(functionsRegister);
            _totalKeyColumns = _inputColumnCount + _partitionCalculateExpressions.Count;

            if (relation.EmitSet)
            {
                _emitList = relation.Emit.ToList();
            }
            else
            {
                _emitList = new List<int>();
                for (int i = 0; i < relation.Input.OutputLength; i++)
                {
                    _emitList.Add(i);
                }
                for (int i = 0; i < relation.WindowFunctions.Count; i++)
                {
                    _emitList.Add(_emitList.Count);
                }
            }

            _auxiliaryStartIndices = new int[functions.Length];
            var auxIndex = functions.Length;
            long maxAffectedBefore = 0;
            for (int i = 0; i < functions.Length; i++)
            {
                _auxiliaryStartIndices[i] = auxIndex;
                auxIndex += functions[i].AuxiliaryStateColumnCount;
                maxAffectedBefore = Math.Max(maxAffectedBefore, functions[i].AffectedRowsBefore);
            }
            _totalStateColumns = auxIndex;
            _maxAffectedRowsBefore = maxAffectedBefore;

            // Null output here means a filter above drops the row.
            List<int> emitRequired = new List<int>();
            for (int i = 0; i < relation.WindowFunctions.Count; i++)
            {
                var options = relation.WindowFunctions[i].Options;
                if (options != null &&
                    options.ContainsKey(BulkWindowFunctionOptions.EmitOnlyWithinMaxRowNumber) &&
                    options.ContainsKey(BulkWindowFunctionOptions.MaxRowNumber))
                {
                    emitRequired.Add(i);
                }
            }
            _emitRequiredFunctions = emitRequired.ToArray();

            var sortLayout = TryBuildSortLayout();
            if (sortLayout != null)
            {
                _sortLayoutColumns = sortLayout.Value.columns;
                _sortLayoutDirections = sortLayout.Value.directions;
                _batchSorter = new ColumnStore.Sort.BatchSorter(_sortLayoutColumns.Length, _sortLayoutDirections);
                _sortLayoutScratch = new IColumn[_sortLayoutColumns.Length];
            }

            var stagedKeyOrder = BuildStagedKeyOrder(out _canUseStagedTree, out _stagedMatchesTreeOrder);
            _stagedCoordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(stagedKeyOrder, _inputColumnCount, "win_stg")
                },
                StagedDefaults,
                executionDataflowBlockOptions.TaskScheduler,
                (_, msg, time) => ProcessBatch(msg, time),
                ProcessPreSortedChunkToChannel,
                AbandonLookups,
                stagedSupported: _canUseStagedTree,
                separateTier2Iterations: true);
        }

        private List<int> BuildStagedKeyOrder(out bool canUseStagedTree, out bool stagedMatchesTreeOrder)
        {
            var keyOrder = new List<int>();
            canUseStagedTree = false;
            stagedMatchesTreeOrder = false;

            if (_inputColumnCount <= 0 || _partitionCalculateExpressions.Count > 0)
            {
                return keyOrder;
            }

            foreach (var partitionExpr in _relation.PartitionBy)
            {
                if (partitionExpr is DirectFieldReference directField &&
                    directField.ReferenceSegment is StructReferenceSegment structSeg &&
                    structSeg.Child == null &&
                    structSeg.Field >= 0 &&
                    structSeg.Field < _inputColumnCount)
                {
                    if (!keyOrder.Contains(structSeg.Field))
                    {
                        keyOrder.Add(structSeg.Field);
                    }
                }
                else
                {
                    keyOrder.Clear();
                    return keyOrder;
                }
            }

            bool allOrderByAscNullsFirst = true;
            bool sawComputedOrderBy = false;
            foreach (var sortField in _relation.OrderBy)
            {
                if (sortField.Expression is DirectFieldReference directField &&
                    directField.ReferenceSegment is StructReferenceSegment structSeg &&
                    structSeg.Child == null &&
                    structSeg.Field >= 0 &&
                    structSeg.Field < _inputColumnCount)
                {
                    if (!sawComputedOrderBy && !keyOrder.Contains(structSeg.Field))
                    {
                        keyOrder.Add(structSeg.Field);
                    }
                    if (sortField.SortDirection != SortDirection.SortDirectionAscNullsFirst &&
                        sortField.SortDirection != SortDirection.SortDirectionUnspecified)
                    {
                        allOrderByAscNullsFirst = false;
                    }
                }
                else
                {
                    sawComputedOrderBy = true;
                    allOrderByAscNullsFirst = false;
                }
            }

            // Z-set consolidation in StagedTree/DeferredInsertBuffer uses DataValueComparer value equivalence.
            if (keyOrder.Count == 0)
            {
                if (_relation.OrderBy.Count == 0)
                {
                    keyOrder.Add(0);
                }
                else
                {
                    // Unpartitioned computed ORDER BY has no raw column prefix correlated with tree order; stay on Tier-2.
                    return keyOrder;
                }
            }

            canUseStagedTree = true;
            stagedMatchesTreeOrder = allOrderByAscNullsFirst && !sawComputedOrderBy;
            return keyOrder;
        }

        private BulkWindowInsertComparer CreateTreeComparer()
        {
            return new BulkWindowInsertComparer(_orderCompareFunction, _partitionColumns, _otherColumns, _sortLayoutColumns, _sortLayoutDirections);
        }

        /// <summary>
        /// Null when an order by key is a computed expression.
        /// </summary>
        private (int[] columns, ColumnStore.Sort.SortColumnDirection[] directions)? TryBuildSortLayout()
        {
            var orderColumns = new List<(int column, ColumnStore.Sort.SortColumnDirection direction)>();
            foreach (var sortField in _relation.OrderBy)
            {
                if (sortField.Expression is not DirectFieldReference directFieldReference ||
                    directFieldReference.ReferenceSegment is not StructReferenceSegment structReferenceSegment ||
                    structReferenceSegment.Child != null)
                {
                    return null;
                }
                ColumnStore.Sort.SortColumnDirection direction;
                switch (sortField.SortDirection)
                {
                    case SortDirection.SortDirectionAscNullsFirst:
                    case SortDirection.SortDirectionUnspecified:
                        direction = ColumnStore.Sort.SortColumnDirection.AscendingNullsFirst;
                        break;
                    case SortDirection.SortDirectionAscNullsLast:
                        direction = ColumnStore.Sort.SortColumnDirection.AscendingNullsLast;
                        break;
                    case SortDirection.SortDirectionDescNullsFirst:
                        direction = ColumnStore.Sort.SortColumnDirection.DescendingNullsFirst;
                        break;
                    case SortDirection.SortDirectionDescNullsLast:
                        direction = ColumnStore.Sort.SortColumnDirection.DescendingNullsLast;
                        break;
                    default:
                        return null;
                }
                orderColumns.Add((structReferenceSegment.Field, direction));
            }

            var columns = new int[_partitionColumns.Count + orderColumns.Count + _otherColumns.Count];
            var directions = new ColumnStore.Sort.SortColumnDirection[columns.Length];
            int index = 0;
            for (int i = 0; i < _partitionColumns.Count; i++)
            {
                columns[index] = _partitionColumns[i];
                directions[index] = ColumnStore.Sort.SortColumnDirection.AscendingNullsFirst;
                index++;
            }
            for (int i = 0; i < orderColumns.Count; i++)
            {
                columns[index] = orderColumns[i].column;
                directions[index] = orderColumns[i].direction;
                index++;
            }
            for (int i = 0; i < _otherColumns.Count; i++)
            {
                columns[index] = _otherColumns[i];
                directions[index] = ColumnStore.Sort.SortColumnDirection.AscendingNullsFirst;
                index++;
            }
            return (columns, directions);
        }

        /// <summary>
        /// True when the row survives the row_number filter above.
        /// </summary>
        private bool ShouldEmitRow(IDataValue[] functionValues)
        {
            for (int i = 0; i < _emitRequiredFunctions.Length; i++)
            {
                if (functionValues[_emitRequiredFunctions[i]].IsNull)
                {
                    return false;
                }
            }
            return true;
        }

        [MemberNotNull(nameof(_partitionColumns), nameof(_partitionCalculateExpressions), nameof(_otherColumns))]
        private void CreatePartitionColumnExpressions(IFunctionsRegister functionsRegister)
        {
            List<int> partitionColumns = new List<int>();
            int extraColumnCounter = _relation.Input.OutputLength;
            List<Action<EventBatchData, int, ColumnStore.Column>> partitionCalculateExpressions = new List<Action<EventBatchData, int, ColumnStore.Column>>();
            foreach (var partitionExpr in _relation.PartitionBy)
            {
                if (partitionExpr is DirectFieldReference directFieldReference &&
                    directFieldReference.ReferenceSegment is StructReferenceSegment structReferenceSegment)
                {
                    partitionColumns.Add(structReferenceSegment.Field);
                }
                else
                {
                    var exprFunc = ColumnProjectCompiler.Compile(partitionExpr, functionsRegister);
                    partitionCalculateExpressions.Add(exprFunc);
                    partitionColumns.Add(extraColumnCounter++);
                }
            }
            _partitionColumns = partitionColumns;
            _partitionCalculateExpressions = partitionCalculateExpressions;

            _otherColumns = new List<int>();
            for (int i = 0; i < _relation.Input.OutputLength; i++)
            {
                if (!_partitionColumns.Contains(i))
                {
                    _otherColumns.Add(i);
                }
            }
        }

        public override string DisplayName => "BulkWindowOperator";

        public override Task Compact()
        {
            return Task.CompletedTask;
        }

        public override Task DeleteAsync()
        {
            return Task.CompletedTask;
        }

        public override async ValueTask DisposeAsync()
        {
            try
            {
                await _stagedCoordinator.DisposeAsync();
            }
            finally
            {
                ReleaseOwnedResources();
            }
            await base.DisposeAsync();
        }

        private void ReleaseOwnedResources()
        {
            _currentBatchPreSorted = false;
            // The batches own the scratch columns, _sortLayoutScratch only borrows from the input
            _markerBatch?.Dispose();
            _partitionScratchBatch?.Dispose();
            _scanStartBatch?.Dispose();
            _markerBatch = null;
            _partitionScratchBatch = null;
            _scanStartBatch = null;
            _markerColumns = null;
            _partitionScratchColumns = null;
            _scanStartColumns = null;

            _seedReader?.Dispose();
            _backwardReader?.Dispose();
            _seedReader = null;
            _backwardReader = null;

            _emitter?.Dispose();
            _emitter = null;

            _scanIterator?.Dispose();
            _scanIterator = null;

            for (int i = 0; i < _functions.Length; i++)
            {
                _functions[i].Dispose();
            }
        }

        public override async Task OnCheckpoint()
        {
            Debug.Assert(_persistentTree != null);
            Debug.Assert(_temporaryTree != null);
            Debug.Assert(_hasSentInitialData != null);

            _stagedCoordinator.EnsureFlushedForCheckpoint("Deferred window data pending at checkpoint, OnCheckpointFlush should have flushed it.");

            await _persistentTree.Commit();
            await _temporaryTree.Commit();
            for (int i = 0; i < _functions.Length; i++)
            {
                await _functions[i].Commit();
            }
            await _hasSentInitialData.Commit();
            await _stateLayout!.Commit();
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnCheckpointFlush()
        {
            return _stagedCoordinator.FlushAll();
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnLockingEventPrepare()
        {
            var flush = _stagedCoordinator.FlushAll();
            if (ReferenceEquals(flush, EmptyAsyncEnumerable<StreamEventBatch>.Instance))
            {
                return SendData();
            }
            return FlushThenSendData(flush);
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnWatermark(Watermark watermark)
        {
            var flush = _stagedCoordinator.OnWatermark();
            if (ReferenceEquals(flush, EmptyAsyncEnumerable<StreamEventBatch>.Instance))
            {
                return SendData();
            }
            return FlushThenSendData(flush);
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushThenSendData(IAsyncEnumerable<StreamEventBatch> flush)
        {
            CancellationToken.ThrowIfCancellationRequested();
            await foreach (var batch in flush)
            {
                yield return batch;
                CancellationToken.ThrowIfCancellationRequested();
            }
            CancellationToken.ThrowIfCancellationRequested();
            await foreach (var batch in SendData())
            {
                yield return batch;
            }
        }

        public override IAsyncEnumerable<StreamEventBatch> OnRecieve(StreamEventBatch msg, long time)
        {
            if (_stagedCoordinator.TryRoute(0, msg, time, out var routed))
            {
                return routed;
            }
            return ProcessBatch(msg, time);
        }

        private async Task ProcessPreSortedChunkToChannel(int targetId, EventBatchWeighted chunk, StagedDrainWriter writer)
        {
            if (chunk.Weights.Count == 0)
            {
                return;
            }
            _currentBatchPreSorted = true;
            var savedInserter = _persistentBulkInserter;
            _persistentBulkInserter = _stagedPersistentBulkInserter ??=
                ((IBPlusTreePrefetchBulkInserter<ColumnRowReference, BulkWindowValue, ColumnKeyStorageContainer, BulkWindowValueContainer>)savedInserter!).CreateLeafPrefetchWrapper();
            try
            {
                var msg = new StreamEventBatch(chunk);
                await foreach (var part in ProcessBatch(msg, 0))
                {
                    await writer.WriteAsync(part);
                }
            }
            finally
            {
                _persistentBulkInserter = savedInserter;
                _currentBatchPreSorted = false;
            }
        }

        private void BeginPrimaryBatch()
        {
            if (!_currentBatchPreSorted && _stagedCoordinator.IsStagedEnabled)
            {
                _primaryTrackWasBuffering = _stagedCoordinator.IsBuffering(0);
                _primaryTrackHitByteCeiling = _stagedCoordinator.TakeNextFlushHitByteCeiling(0);
                _primaryTrackMissesBefore = _primaryTrackWasBuffering ? _persistentTree!.CacheMisses : 0;
            }
            else
            {
                _primaryTrackWasBuffering = false;
                _primaryTrackHitByteCeiling = false;
                _primaryTrackMissesBefore = 0;
            }
        }

        private void EndPrimaryBatch(int rowCount, int leafHits)
        {
            if (_currentBatchPreSorted)
            {
                return;
            }
            long missesDelta = (_primaryTrackWasBuffering && _stagedCoordinator.IsStagedEnabled)
                ? _persistentTree!.CacheMisses - _primaryTrackMissesBefore
                : 0;
            _stagedCoordinator.RecordPrimaryBatch(0, rowCount, leafHits, missesDelta, _primaryTrackWasBuffering, _primaryTrackHitByteCeiling);
        }

        private void AbandonLookups()
        {
            _currentBatchPreSorted = false;
            _emitter?.DiscardPending();
            if (_keyScratch.Length > 0)
            {
                Array.Clear(_keyScratch);
            }
            if (_valueScratch.Length > 0)
            {
                Array.Clear(_valueScratch);
            }
            if (_sortLayoutScratch != null && _sortLayoutScratch.Length > 0)
            {
                Array.Clear(_sortLayoutScratch);
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> ProcessBatch(StreamEventBatch msg, long time)
        {
            Debug.Assert(_persistentBulkInserter != null);
            Debug.Assert(_temporaryBulkInserter != null);
            Debug.Assert(_emitter != null);
            Debug.Assert(_eventsInCounter != null);
            Debug.Assert(_eventsOutCounter != null);
            Debug.Assert(_hasSentInitialData != null);

            var dataCount = msg.Data.Weights.Count;
            if (dataCount == 0)
            {
                yield break;
            }
            _eventsInCounter.Add(dataCount);

            bool completed = false;
            try
            {
                // Partition expressions that are not direct column references.
                ColumnStore.Column[] extraPartitionColumns = _partitionCalculateExpressions.Count > 0
                    ? new ColumnStore.Column[_partitionCalculateExpressions.Count]
                    : Array.Empty<ColumnStore.Column>();
                try
                {
                    for (int i = 0; i < extraPartitionColumns.Length; i++)
                    {
                        extraPartitionColumns[i] = new ColumnStore.Column(MemoryAllocator);
                    }

                    IColumn[] columns = new IColumn[_totalKeyColumns];
                    for (int i = 0; i < msg.Data.EventBatchData.Columns.Count; i++)
                    {
                        columns[i] = msg.Data.EventBatchData.Columns[i];
                    }
                    for (int i = 0; i < extraPartitionColumns.Length; i++)
                    {
                        columns[msg.Data.EventBatchData.Columns.Count + i] = extraPartitionColumns[i];
                    }
                    var extendedBatch = new EventBatchData(columns);

                    for (int k = 0; k < _partitionCalculateExpressions.Count; k++)
                    {
                        var expression = _partitionCalculateExpressions[k];
                        var targetColumn = extraPartitionColumns[k];
                        for (int i = 0; i < dataCount; i++)
                        {
                            expression(msg.Data.EventBatchData, i, targetColumn);
                        }
                    }

                    var scratchSize = dataCount;
                    if (_keyScratch.Length < scratchSize)
                    {
                        _keyScratch = new ColumnRowReference[scratchSize];
                        _valueScratch = new BulkWindowValue[scratchSize];
                        _tempValueScratch = new int[scratchSize];
                        _duplicateTagScratch = new int[scratchSize];
                        _sortIndicesScratch = new int[scratchSize];
                    }

                    Debug.Assert(_markerComparer != null);
                    var totalByteSize = extendedBatch.GetByteSize();
                    var mutator = new BulkWindowMutator(_emitter, _functions.Length, _totalStateColumns, _mutatorScratch, _emitRequiredFunctions);

                    // Bulk inserter requires row index to equal array index.
                    for (int i = 0; i < dataCount; i++)
                    {
                        _keyScratch[i] = new ColumnRowReference()
                        {
                            referenceBatch = extendedBatch,
                            RowIndex = i
                        };
                        _valueScratch[i] = new BulkWindowValue()
                        {
                            weight = msg.Data.Weights[i]
                        };
                        _tempValueScratch[i] = 1;
                    }

                    int[] sortedIndices;
                    if (_currentBatchPreSorted && _stagedMatchesTreeOrder)
                    {
                        _preSortedSkipCount++;
                        for (int i = 0; i < dataCount; i++)
                        {
                            _sortIndicesScratch[i] = i;
                            _duplicateTagScratch[i] = i;
                        }
#if DEBUG
                        for (int i = 1; i < dataCount; i++)
                        {
                            var prev = _keyScratch[i - 1];
                            var curr = _keyScratch[i];
                            Debug.Assert(_markerComparer.CompareTo(in prev, in curr) < 0,
                                "Pre-sorted staged chunk violated strict ascending persistent tree order.");
                        }
#endif
                        sortedIndices = _sortIndicesScratch;
                    }
                    else if (_batchSorter != null)
                    {
                        sortedIndices = SortBatchWithRadix(extendedBatch, dataCount);
                    }
                    else
                    {
                        sortedIndices = _persistentBulkInserter.SortAndGetIndices(_keyScratch, dataCount);

                        int currentTag = 0;
                        _duplicateTagScratch[0] = 0;
                        for (int i = 1; i < dataCount; i++)
                        {
                            var previous = _keyScratch[sortedIndices[i - 1]];
                            var current = _keyScratch[sortedIndices[i]];
                            if (_markerComparer.CompareTo(in previous, in current) != 0)
                            {
                                currentTag++;
                            }
                            _duplicateTagScratch[i] = currentTag;
                        }
                    }

                    BeginPrimaryBatch();
                    int totalLeafHits = 0;

                    // Chunked so retractions do not all accumulate before emission.
                    // Chunks end on a duplicate boundary so equal rows share one apply.
                    for (int chunkStart = 0; chunkStart < dataCount;)
                    {
                        var chunkEnd = Math.Min(chunkStart + ReceiveChunkSize, dataCount);
                        while (chunkEnd < dataCount && _duplicateTagScratch[chunkEnd] == _duplicateTagScratch[chunkEnd - 1])
                        {
                            chunkEnd++;
                        }
                        var chunkLength = chunkEnd - chunkStart;

                        var chunkSortedIndices = sortedIndices;
                        var chunkTags = _duplicateTagScratch;
                        if (chunkStart > 0 || chunkEnd < dataCount)
                        {
                            if (_chunkSortedIndices.Length < chunkLength)
                            {
                                _chunkSortedIndices = new int[chunkLength];
                                _chunkTagScratch = new int[chunkLength];
                            }
                            Array.Copy(sortedIndices, chunkStart, _chunkSortedIndices, 0, chunkLength);
                            Array.Copy(_duplicateTagScratch, chunkStart, _chunkTagScratch, 0, chunkLength);
                            chunkSortedIndices = _chunkSortedIndices;
                            chunkTags = _chunkTagScratch;
                        }

                        var chunkByteSize = (int)((long)totalByteSize * chunkLength / dataCount) + (chunkLength * 8);
                        await _persistentBulkInserter.ApplyBatch(_keyScratch, _valueScratch, chunkLength, chunkSortedIndices, chunkTags, mutator, chunkByteSize);
                        totalLeafHits += _persistentBulkInserter.LeafHitCount;

                        if (_hasSentInitialData.Value)
                        {
                            await _temporaryBulkInserter.ApplyBatch(_keyScratch, _tempValueScratch, chunkLength, chunkSortedIndices, chunkTags, new BulkTemporaryMutator(), chunkByteSize);
                        }

                        // Retractions reference the extended batch, copy before disposal.
                        _emitter.FlushPending();

                        if (_emitter.Count >= OutputBatchSize)
                        {
                            var chunkBatch = _emitter.GetCurrentBatch();
                            _eventsOutCounter.Add(chunkBatch.Weights.Count);
                            yield return new StreamEventBatch(chunkBatch);
                        }

                        chunkStart = chunkEnd;
                    }

                    EndPrimaryBatch(dataCount, totalLeafHits);
                }
                finally
                {
                    for (int i = 0; i < extraPartitionColumns.Length; i++)
                    {
                        extraPartitionColumns[i]?.Dispose();
                    }
                }

                if (_emitter.Count > 0)
                {
                    var batch = _emitter.GetCurrentBatch();
                    _eventsOutCounter.Add(batch.Weights.Count);
                    yield return new StreamEventBatch(batch);
                }

                completed = true;
            }
            finally
            {
                if (!completed)
                {
                    AbandonLookups();
                }
            }
        }

        /// <summary>
        /// Sorts and tags the batch in one radix pass.
        /// </summary>
        private int[] SortBatchWithRadix(EventBatchData extendedBatch, int dataCount)
        {
            Debug.Assert(_batchSorter != null);
            Debug.Assert(_sortLayoutColumns != null);
            Debug.Assert(_sortLayoutScratch != null);

            for (int i = 0; i < dataCount; i++)
            {
                _sortIndicesScratch[i] = i;
            }
            for (int k = 0; k < _sortLayoutColumns.Length; k++)
            {
                _sortLayoutScratch[k] = extendedBatch.Columns[_sortLayoutColumns[k]];
            }
            var indexSpan = _sortIndicesScratch.AsSpan(0, dataCount);
            var tagSpan = _duplicateTagScratch.AsSpan(0, dataCount);
            _batchSorter.SortDataWithTags(_sortLayoutScratch, ref indexSpan, ref tagSpan);
            return _sortIndicesScratch;
        }

        private async IAsyncEnumerable<StreamEventBatch> SendData()
        {
            Debug.Assert(_hasSentInitialData != null);
            Debug.Assert(_emitter != null);
            Debug.Assert(_eventsOutCounter != null);
            Debug.Assert(_temporaryTree != null);

            if (!_hasSentInitialData.Value)
            {
                await foreach (var batch in InitialFullCompute())
                {
                    _eventsOutCounter.Add(batch.Data.Weights.Count);
                    yield return batch;
                }
                // Only after real data, an empty checkpoint must not burn the fast path.
                if (_initialComputeSawData)
                {
                    _hasSentInitialData.Value = true;
                }
                yield break;
            }

            Debug.Assert(_markerColumns != null);
            Debug.Assert(_markerBatch != null);
            Debug.Assert(_partitionSeekComparer != null);

            using var temporaryTreeIterator = _temporaryTree.CreateIterator();
            await temporaryTreeIterator.SeekFirst();

            ClearMarkers();

            await foreach (var partitionPage in temporaryTreeIterator)
            {
                foreach (var markerKv in partitionPage)
                {
                    var markerRow = markerKv.Key;
                    if (_markerCount > 0)
                    {
                        var lastMarker = new ColumnRowReference()
                        {
                            referenceBatch = _markerBatch,
                            RowIndex = _markerCount - 1
                        };
                        if (_partitionSeekComparer.CompareTo(in lastMarker, in markerRow) != 0)
                        {
                            await foreach (var batch in ScanPartition())
                            {
                                _eventsOutCounter.Add(batch.Data.Weights.Count);
                                yield return batch;
                            }
                            ClearMarkers();
                        }
                    }
                    for (int c = 0; c < _totalKeyColumns; c++)
                    {
                        _markerColumns[c].Add(markerRow.referenceBatch.Columns[c].GetValueAt(markerRow.RowIndex, default));
                    }
                    _markerCount++;
                }
            }

            if (_markerCount > 0)
            {
                await foreach (var batch in ScanPartition())
                {
                    _eventsOutCounter.Add(batch.Data.Weights.Count);
                    yield return batch;
                }
                ClearMarkers();
            }

            if (_emitter.Count > 0)
            {
                var batch = _emitter.GetCurrentBatch();
                _eventsOutCounter.Add(batch.Weights.Count);
                yield return new StreamEventBatch(batch);
            }

            await _temporaryTree.Clear();
        }

        private void ClearMarkers()
        {
            Debug.Assert(_markerColumns != null);
            for (int c = 0; c < _totalKeyColumns; c++)
            {
                _markerColumns[c].Clear();
            }
            _markerCount = 0;
        }

        /// <summary>
        /// Recomputes the marked partition until every function is stable.
        /// </summary>
        private async IAsyncEnumerable<StreamEventBatch> ScanPartition()
        {
            Debug.Assert(_markerBatch != null);
            Debug.Assert(_scanIterator != null);
            Debug.Assert(_seedReader != null);
            Debug.Assert(_emitter != null);
            Debug.Assert(_markerComparer != null);
            Debug.Assert(_partitionRangeComparer != null);
            Debug.Assert(_partitionSeekComparer != null);
            Debug.Assert(_rowContext != null);

            var firstMarker = new ColumnRowReference()
            {
                referenceBatch = _markerBatch,
                RowIndex = 0
            };

            // Walk back far enough to cover frames that reach ahead.
            var scanAnchor = firstMarker;
            bool fromPartitionStart = _maxAffectedRowsBefore == long.MaxValue;
            if (!fromPartitionStart && _maxAffectedRowsBefore > 0)
            {
                Debug.Assert(_backwardReader != null);
                Debug.Assert(_scanStartColumns != null);
                Debug.Assert(_scanStartBatch != null);

                await _backwardReader.Reset(firstMarker);
                long walked = 0;
                bool anchorFound = false;
                while (walked < _maxAffectedRowsBefore && await _backwardReader.MoveNextRow())
                {
                    walked += _backwardReader.Weight;
                    anchorFound = true;
                }
                if (anchorFound && walked < _maxAffectedRowsBefore)
                {
                    // Walk hit the partition start, scan from the first row.
                    fromPartitionStart = true;
                }
                else if (anchorFound)
                {
                    for (int c = 0; c < _totalKeyColumns; c++)
                    {
                        _scanStartColumns[c].UpdateAt(0, _backwardReader.Batch.Columns[c].GetValueAt(_backwardReader.RowIndex, default));
                    }
                    scanAnchor = new ColumnRowReference()
                    {
                        referenceBatch = _scanStartBatch,
                        RowIndex = 0
                    };
                }
                // With no rows before the first marker the scan starts at the marker itself.
            }

            if (fromPartitionStart)
            {
                await _scanIterator.Seek(firstMarker, _partitionSeekComparer);
                _seedReader.ResetEmpty();
            }
            else
            {
                await _scanIterator.Seek(scanAnchor);
                await _seedReader.Reset(scanAnchor);
            }

            for (int f = 0; f < _functions.Length; f++)
            {
                await _functions[f].StartScan(firstMarker, _seedReader, fromPartitionStart);
            }

            int markerIndex = 0;
            // Logical rows from the last change to the next row.
            long nextRowDistance = long.MaxValue / 2;

            var enumerator = _scanIterator.GetAsyncEnumerator();
            bool firstPage = true;
            bool stop = false;

            while (!stop && await enumerator.MoveNextAsync())
            {
                var page = enumerator.Current;
                if (page.CurrentPage == null || page.Keys == null || page.Keys.Count == 0)
                {
                    continue;
                }

                _partitionRangeComparer.FindIndex(in firstMarker, page.Keys);
                if (_partitionRangeComparer.noMatch)
                {
                    if (firstPage)
                    {
                        firstPage = false;
                        continue;
                    }
                    break;
                }

                int startIndex = _partitionRangeComparer.start;
                int endIndex = _partitionRangeComparer.end;

                if (firstPage && !fromPartitionStart)
                {
                    var bounds = _markerComparer.FindBoundries(in scanAnchor, page.Keys, startIndex, endIndex);
                    var lower = bounds.lowerBounds;
                    if (lower < 0)
                    {
                        lower = ~lower;
                    }
                    startIndex = lower;
                }
                firstPage = false;

                if (startIndex > endIndex)
                {
                    if (endIndex >= page.Keys.Count - 1)
                    {
                        // The partition may continue on the next page.
                        continue;
                    }
                    break;
                }

                bool pageDirty = false;
                var keyBatch = page.Keys.Data;
                var values = page.Values;
                var leaf = page.CurrentPage;

                for (int i = startIndex; i <= endIndex; i++)
                {
                    bool consumedMarker = false;
                    while (markerIndex < _markerCount)
                    {
                        var marker = new ColumnRowReference()
                        {
                            referenceBatch = _markerBatch,
                            RowIndex = markerIndex
                        };
                        var currentRow = new ColumnRowReference()
                        {
                            referenceBatch = keyBatch,
                            RowIndex = i
                        };
                        if (_markerComparer.CompareTo(in marker, in currentRow) <= 0)
                        {
                            markerIndex++;
                            consumedMarker = true;
                        }
                        else
                        {
                            break;
                        }
                    }
                    if (consumedMarker)
                    {
                        nextRowDistance = 0;
                    }

                    var weight = values._weights.Get(i);
                    if (weight <= 0)
                    {
                        continue;
                    }

                    var rowDistance = nextRowDistance;
                    var rowChanged = await ProcessLogicalRows(leaf, keyBatch, values, i, weight, rowDistance);
                    pageDirty |= rowChanged;

                    // A changed row can hide a weight change.
                    nextRowDistance = consumedMarker ? 1 : nextRowDistance + weight;

                    if (markerIndex >= _markerCount)
                    {
                        bool allStable = true;
                        for (int f = 0; f < _functions.Length; f++)
                        {
                            var function = _functions[f];
                            // Stable when no later frame can contain the change,
                            // or the row kept its stored values far enough after it.
                            bool stable = nextRowDistance > function.AffectedRowsAfter ||
                                (function.StableByValueEquality &&
                                    rowDistance >= Math.Max(1L, function.EqualityStableAfterRows) &&
                                    _rowValueStable[f]);
                            if (!stable)
                            {
                                allStable = false;
                                break;
                            }
                        }
                        if (allStable)
                        {
                            stop = true;
                            break;
                        }
                    }
                }

                // Emitter references this page's batch, copy out before release.
                _emitter.FlushPending();

                if (pageDirty)
                {
                    await page.SavePage(false);
                }

                if (_emitter.Count >= OutputBatchSize)
                {
                    yield return new StreamEventBatch(_emitter.GetCurrentBatch());
                }

                if (!stop && endIndex < page.Keys.Count - 1)
                {
                    // The partition ended within this page.
                    break;
                }
            }

            for (int f = 0; f < _functions.Length; f++)
            {
                await _functions[f].EndScan();
            }
        }

        /// <summary>
        /// Computes and emits every duplicate of a row, true when the page changed.
        /// The leaf lock is a thread affine monitor, so every enter and exit sits in this frame
        /// with no await between them, it is only dropped around a compute that suspends.
        /// </summary>
        private async ValueTask<bool> ProcessLogicalRows(
            ILockableObject leaf,
            EventBatchData keyBatch,
            BulkWindowValueContainer values,
            int rowIndex,
            int weight,
            long rowsSinceChange)
        {
            Debug.Assert(_rowContext != null);
            Debug.Assert(_emitter != null);

            var context = _rowContext;
            context.Batch = keyBatch;
            context.RowIndex = rowIndex;
            context.Weight = weight;
            context.Values = values;

            var storedLength = _functions.Length > 0 ? values._functionStates[0].GetListLength(rowIndex) : 0;
            bool pageDirty = false;

            for (int f = 0; f < _functions.Length; f++)
            {
                _rowValueStable[f] = true;
            }

            leaf.EnterWriteLock();
            try
            {
                for (int dup = 0; dup < weight; dup++)
                {
                    context.DupIndex = dup;
                    context.RowsSinceLastChange = rowsSinceChange + dup;

                    bool anyChanged = false;
                    for (int f = 0; f < _functions.Length; f++)
                    {
                        context.ResetPendingAux();
                        if (!_functions[f].TryComputeRow(context, _resultContainers[f]))
                        {
                            var compute = _functions[f].ComputeRow(context, _resultContainers[f]);
                            if (compute.IsCompleted)
                            {
                                compute.GetAwaiter().GetResult();
                            }
                            else
                            {
                                // The continuation may resume on another thread, never await holding the lock.
                                leaf.ExitWriteLock();
                                try
                                {
                                    await compute;
                                }
                                finally
                                {
                                    leaf.EnterWriteLock();
                                }
                            }
                        }
                        if (context._pendingAuxCount > 0 && ApplyPendingAux(values, rowIndex, dup))
                        {
                            _rowValueStable[f] = false;
                            pageDirty = true;
                        }
                    }

                    if (dup < storedLength)
                    {
                        bool valueChanged = false;
                        for (int f = 0; f < _functions.Length; f++)
                        {
                            _oldValueScratch[f] = values._functionStates[f].GetListElementValue(rowIndex, dup);
                            if (DataValueComparer.Instance.Compare(_oldValueScratch[f], _resultContainers[f]) != 0)
                            {
                                valueChanged = true;
                                _rowValueStable[f] = false;
                            }
                        }
                        if (valueChanged)
                        {
                            anyChanged = true;
                            // A suppressed row was never sent, nothing to retract.
                            if (ShouldEmitRow(_oldValueScratch))
                            {
                                _emitter.AddOutputRow(keyBatch, rowIndex, _oldValueScratch, -1);
                            }
                            for (int f = 0; f < _functions.Length; f++)
                            {
                                values._functionStates[f].UpdateListElement(rowIndex, dup, _resultContainers[f]);
                            }
                            if (ShouldEmitRow(_resultValues))
                            {
                                _emitter.AddOutputRow(keyBatch, rowIndex, _resultValues, 1);
                            }
                        }
                    }
                    else
                    {
                        anyChanged = true;
                        for (int f = 0; f < _functions.Length; f++)
                        {
                            values._functionStates[f].AppendToList(rowIndex, _resultContainers[f]);
                            _rowValueStable[f] = false;
                        }
                        if (ShouldEmitRow(_resultValues))
                        {
                            _emitter.AddOutputRow(keyBatch, rowIndex, _resultValues, 1);
                        }
                    }

                    if (anyChanged)
                    {
                        values.SetPreviousValueSent(rowIndex);
                        pageDirty = true;
                    }
                }
            }
            finally
            {
                leaf.ExitWriteLock();
            }

            return pageDirty;
        }

        /// <summary>
        /// Applies buffered auxiliary values, true when any changed. Page lock must be held.
        /// </summary>
        private bool ApplyPendingAux(BulkWindowValueContainer values, int rowIndex, int dupIndex)
        {
            Debug.Assert(_rowContext != null);
            var context = _rowContext;
            bool changed = false;
            for (int i = 0; i < context._pendingAuxCount; i++)
            {
                var slot = context._pendingAuxSlots[i];
                var value = context._pendingAuxValues[slot]!;
                var list = values._functionStates[slot];
                var listLength = list.GetListLength(rowIndex);
                if (dupIndex < listLength)
                {
                    var existing = list.GetListElementValue(rowIndex, dupIndex);
                    if (DataValueComparer.Instance.Compare(existing, value) != 0)
                    {
                        list.UpdateListElement(rowIndex, dupIndex, value);
                        changed = true;
                    }
                }
                else
                {
                    Debug.Assert(dupIndex == listLength, "Auxiliary state must be appended in duplicate order");
                    list.AppendToList(rowIndex, value);
                    changed = true;
                }
            }
            return changed;
        }

        /// <summary>
        /// First computation after start, scans and emits the whole tree.
        /// </summary>
        private async IAsyncEnumerable<StreamEventBatch> InitialFullCompute()
        {
            Debug.Assert(_scanIterator != null);
            Debug.Assert(_seedReader != null);
            Debug.Assert(_emitter != null);
            Debug.Assert(_partitionRangeComparer != null);
            Debug.Assert(_partitionScratchColumns != null);
            Debug.Assert(_partitionScratchBatch != null);

            _initialComputeSawData = false;
            await _scanIterator.SeekFirst();
            var enumerator = _scanIterator.GetAsyncEnumerator();

            var partitionRow = new ColumnRowReference()
            {
                referenceBatch = _partitionScratchBatch,
                RowIndex = 0
            };
            bool hasPartition = false;

            while (await enumerator.MoveNextAsync())
            {
                var page = enumerator.Current;
                if (page.CurrentPage == null || page.Keys == null || page.Keys.Count == 0)
                {
                    continue;
                }

                var keyBatch = page.Keys.Data;
                var values = page.Values;
                var leaf = page.CurrentPage;
                bool pageDirty = false;
                _initialComputeSawData = true;

                int index = 0;
                while (index < page.Keys.Count)
                {
                    int endIndex;
                    if (hasPartition)
                    {
                        _partitionRangeComparer.FindIndex(in partitionRow, page.Keys);
                        if (!_partitionRangeComparer.noMatch && index >= _partitionRangeComparer.start && index <= _partitionRangeComparer.end)
                        {
                            endIndex = _partitionRangeComparer.end;
                        }
                        else
                        {
                            // Starting a partition can read other pages.
                            await StartNewPartition(keyBatch, index);
                            _partitionRangeComparer.FindIndex(in partitionRow, page.Keys);
                            endIndex = _partitionRangeComparer.end;
                        }
                    }
                    else
                    {
                        await StartNewPartition(keyBatch, index);
                        hasPartition = true;
                        _partitionRangeComparer.FindIndex(in partitionRow, page.Keys);
                        endIndex = _partitionRangeComparer.end;
                    }

                    for (int i = index; i <= endIndex; i++)
                    {
                        var weight = values._weights.Get(i);
                        if (weight <= 0)
                        {
                            continue;
                        }
                        var rowChanged = await ProcessLogicalRows(leaf, keyBatch, values, i, weight, long.MaxValue / 2);
                        pageDirty |= rowChanged;
                    }

                    index = endIndex + 1;
                }

                // Emitter references this page's batch, copy out before release.
                _emitter.FlushPending();

                if (pageDirty)
                {
                    await page.SavePage(false);
                }

                if (_emitter.Count >= OutputBatchSize)
                {
                    yield return new StreamEventBatch(_emitter.GetCurrentBatch());
                }
            }

            if (hasPartition)
            {
                for (int f = 0; f < _functions.Length; f++)
                {
                    await _functions[f].EndScan();
                }
            }

            if (_emitter.Count > 0)
            {
                yield return new StreamEventBatch(_emitter.GetCurrentBatch());
            }
        }

        private async ValueTask StartNewPartition(EventBatchData keyBatch, int rowIndex)
        {
            Debug.Assert(_partitionScratchColumns != null);
            Debug.Assert(_partitionScratchBatch != null);
            Debug.Assert(_seedReader != null);

            for (int f = 0; f < _functions.Length; f++)
            {
                await _functions[f].EndScan();
            }

            for (int c = 0; c < _totalKeyColumns; c++)
            {
                _partitionScratchColumns[c].UpdateAt(0, keyBatch.Columns[c].GetValueAt(rowIndex, default));
            }

            _seedReader.ResetEmpty();
            var partitionRow = new ColumnRowReference()
            {
                referenceBatch = _partitionScratchBatch,
                RowIndex = 0
            };
            for (int f = 0; f < _functions.Length; f++)
            {
                await _functions[f].StartScan(partitionRow, _seedReader, true);
            }
        }

        protected override async Task InitializeOrRestore(IStateManagerClient stateManagerClient)
        {
            if (_eventsOutCounter == null)
            {
                _eventsOutCounter = Metrics.CreateCounter<long>("events");
            }
            if (_eventsInCounter == null)
            {
                _eventsInCounter = Metrics.CreateCounter<long>("events_processed");
            }

            // Abandon any previous-generation drains and release owned native resources before mutating state fields.
            await _stagedCoordinator.InitializeOrRestore(stateManagerClient, MemoryAllocator, Metrics, CancellationToken);
            ReleaseOwnedResources();

            // Old operator state has an incompatible layout, restoring it silently would be wrong.
            if (stateManagerClient.StateExists("persistent"))
            {
                throw new InvalidOperationException(
                    "Found existing window operator state written by the previous non bulk window operator. " +
                    "The bulk window operator stores its state differently and cannot restore it. " +
                    "Reset the stream state, or run a version that uses the previous window operator.");
            }

            _hasSentInitialData = await stateManagerClient.GetOrCreateObjectStateAsync<bool>("initialDataSent");

            // A changed layout would silently read shifted state columns.
            var auxCounts = new string[_functions.Length];
            for (int f = 0; f < _functions.Length; f++)
            {
                auxCounts[f] = _functions[f].AuxiliaryStateColumnCount.ToString();
            }
            var layout = string.Join(",", auxCounts);
            _stateLayout = await stateManagerClient.GetOrCreateObjectStateAsync<string>("state_layout");
            if (_stateLayout.Value == null)
            {
                _stateLayout.Value = layout;
            }
            else if (_stateLayout.Value != layout)
            {
                throw new InvalidOperationException(
                    $"Found existing bulk window operator state with a different function state layout, stored auxiliary column counts '{_stateLayout.Value}' but this version uses '{layout}'. " +
                    "Reset the stream state, or run a version with a matching window function state layout.");
            }

            _persistentTree = await stateManagerClient.GetOrCreateTree("persistent_v1",
                new BPlusTreeOptions<ColumnRowReference, BulkWindowValue, ColumnKeyStorageContainer, BulkWindowValueContainer>()
                {
                    Comparer = CreateTreeComparer(),
                    KeySerializer = new ColumnStoreSerializer(_totalKeyColumns, MemoryAllocator),
                    ValueSerializer = new BulkWindowValueContainerSerializer(_totalStateColumns, MemoryAllocator),
                    MemoryAllocator = MemoryAllocator,
                    UseByteBasedPageSizes = true,
                    // Results are written into stored rows later: leaves need the room
                    InOrderSplits = false,
                    UsePreviousPointers = true
                });
            _persistentBulkInserter = _persistentTree.CreateBulkInserter();
            _stagedPersistentBulkInserter = null;
            _scanIterator = _persistentTree.CreateIterator();
            if (_canUseStagedTree &&
                _sortLayoutDirections != null &&
                _sortLayoutDirections.All(d => d == ColumnStore.Sort.SortColumnDirection.AscendingNullsFirst))
            {
                _stagedCoordinator.SetKeyRouter(0, _persistentTree as IBPlusTreeKeyRouter<ColumnRowReference>);
            }

            _temporaryTree = await stateManagerClient.GetOrCreateTree("temporary_v1",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
                {
                    Comparer = CreateTreeComparer(),
                    KeySerializer = new ColumnStoreSerializer(_totalKeyColumns, MemoryAllocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(MemoryAllocator),
                    MemoryAllocator = MemoryAllocator,
                    UseByteBasedPageSizes = true
                });
            _temporaryBulkInserter = _temporaryTree.CreateBulkInserter();

            _emitter = new BulkWindowEmitter(_inputColumnCount, _emitList, MemoryAllocator);
            _markerComparer = CreateTreeComparer();
            _partitionRangeComparer = new BulkWindowPartitionComparer(_partitionColumns);
            _partitionSeekComparer = new BulkWindowPartitionComparer(_partitionColumns);
            _backwardReader = new BulkWindowBackwardPartitionReader(
                _persistentTree,
                CreateTreeComparer(),
                _partitionColumns);
            _seedReader = new BulkWindowSeedReader(_backwardReader, _totalKeyColumns, _totalStateColumns, MemoryAllocator);
            _rowContext = new BulkWindowRowContext(_totalStateColumns);

            _resultContainers = new DataValueContainer[_functions.Length];
            _resultValues = new IDataValue[_functions.Length];
            _oldValueScratch = new IDataValue[_functions.Length];
            _mutatorScratch = new IDataValue[_functions.Length];
            _rowValueStable = new bool[_functions.Length];
            for (int f = 0; f < _functions.Length; f++)
            {
                _resultContainers[f] = new DataValueContainer();
                _resultValues[f] = _resultContainers[f];
            }

            _markerColumns = new ColumnStore.Column[_totalKeyColumns];
            _partitionScratchColumns = new ColumnStore.Column[_totalKeyColumns];
            _scanStartColumns = new ColumnStore.Column[_totalKeyColumns];
            for (int c = 0; c < _totalKeyColumns; c++)
            {
                _markerColumns[c] = new ColumnStore.Column(MemoryAllocator);
                _partitionScratchColumns[c] = new ColumnStore.Column(MemoryAllocator);
                _partitionScratchColumns[c].Add(NullValue.Instance);
                _scanStartColumns[c] = new ColumnStore.Column(MemoryAllocator);
                _scanStartColumns[c].Add(NullValue.Instance);
            }
            _markerBatch = new EventBatchData(_markerColumns);
            _partitionScratchBatch = new EventBatchData(_partitionScratchColumns);
            _scanStartBatch = new EventBatchData(_scanStartColumns);
            _markerCount = 0;

            for (int f = 0; f < _functions.Length; f++)
            {
                await _functions[f].Initialize(new BulkWindowFunctionContext()
                {
                    PersistentTree = _persistentTree,
                    PartitionColumns = _partitionColumns,
                    OrderBy = _relation.OrderBy,
                    FunctionsRegister = _functionsRegister,
                    CreateInsertComparer = () => CreateTreeComparer(),
                    FunctionIndex = f,
                    AuxiliaryColumnStartIndex = _auxiliaryStartIndices[f],
                    MemoryAllocator = MemoryAllocator,
                    StateManagerClient = stateManagerClient.GetChildManager(f.ToString())
                });
            }
        }
    }
}
