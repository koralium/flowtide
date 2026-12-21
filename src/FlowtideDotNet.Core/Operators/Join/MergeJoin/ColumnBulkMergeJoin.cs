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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Utils;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Operators.Join.MergeJoin
{
    internal struct JoinWeightsMutator : IRowMutator<ColumnRowReference, JoinWeights>
    {
        private readonly int numberOfColumns;

        public JoinWeightsMutator(int numberOfColumns)
        {
            this.numberOfColumns = numberOfColumns;
        }
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
        {
            var batch = keys[0].referenceBatch;
            for(int i = 0; i < numberOfColumns; i++)
            {
                batch.Columns[i].GetPrefixSumByteSizes(indices, sizes);
            }

            const int joinWeightsValueSize = 8;
            var cumulativeValueBytes = 0;
            for (int i = 0; i < indices.Length; i++)
            {
                cumulativeValueBytes += joinWeightsValueSize;
                sizes[i] += cumulativeValueBytes;
            }
        }

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in JoinWeights existingData, ref JoinWeights incomingData, int sortedIndex)
        {
            if (exists)
            {
                incomingData.weight += existingData.weight;
                incomingData.joinWeight += existingData.joinWeight;
                if (incomingData.weight == 0)
                {
                    return GenericWriteOperation.Delete;
                }
                return GenericWriteOperation.Upsert;
            }
            if (incomingData.weight == 0)
            {
                // A row without weight is not stored
                return GenericWriteOperation.None;
            }
            return GenericWriteOperation.Upsert;
        }
    }

    internal class ColumnBulkMergeJoin : MultipleInputVertex<StreamEventBatch>
    {
        protected IBPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>? _leftTree;
        protected IBPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>? _rightTree;
        private IBPlusTreeBulkInserter<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>? _leftInserter;
        private IBPlusTreeBulkInserter<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>? _rightInserter;
        private IBPlusTreeBulkInserter<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>? _stagedLeftInserter;
        private IBPlusTreeBulkInserter<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>? _stagedRightInserter;
        private IBplusTreeBulkSearch<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer, MergeJoinSearchComparer>? _rightSearcher;
        private IBplusTreeBulkSearch<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer, MergeJoinSearchComparer>? _leftSearcher;

        private readonly BatchSorter _leftBatchSorter;
        private readonly BatchSorter _rightBatchSorter;
        private readonly IColumn[] _leftSortColumns;
        private readonly IColumn[] _rightSortColumns;
        private int[] _sortedIndicesBuffer = Array.Empty<int>();
        private int[] _duplicatesTagBuffer = Array.Empty<int>();

        private readonly MergeJoinRelation _mergeJoinRelation;
        private readonly MergeJoinInsertComparer _leftInsertComparer;
        private readonly MergeJoinInsertComparer _rightInsertComparer;
        private readonly MergeJoinSearchComparer _searchLeftComparer;
        private readonly MergeJoinSearchComparer _searchRightComparer;

        private readonly List<int> _leftOutputColumns;
        private readonly List<int> _rightOutputColumns;

        private readonly List<int> _leftOutputIndices;
        private readonly List<int> _rightOutputIndices;

        // Metrics
        private ICounter<long>? _eventsCounter;
        protected ICounter<long>? _eventsProcessed;

        internal const string DisableStagedTreeSwitchName = "FlowtideDotNet.DisableMergeJoinStagedTree";

        internal static readonly StagedTreeDefaults StagedDefaults = new StagedTreeDefaults(DisableStagedTreeSwitchName);

        /// <summary>
        /// Enables Tier-3 double-buffered ephemeral B+ tree staging for scattered inputs.
        /// </summary>
        internal static bool StagedTreeBuffering
        {
            get => StagedDefaults.Buffering;
            set => StagedDefaults.Buffering = value;
        }

        /// <summary>
        /// Maximum active staged bytes before applying backpressure (0 = unbounded, spills to temp disk).
        /// </summary>
        internal static long StagedTreeMaxBytes
        {
            get => StagedDefaults.MaxBytes;
            set => StagedDefaults.MaxBytes = value;
        }

        /// <summary>
        /// Minimum active staged bytes before swapping into background drain.
        /// </summary>
        internal static long StagedTreeMinSwapBytes
        {
            get => StagedDefaults.MinSwapBytes;
            set => StagedDefaults.MinSwapBytes = value;
        }

        /// <summary>
        /// Maximum sorted leaf pages read per background drain chunk.
        /// </summary>
        internal static int StagedTreeDrainPages
        {
            get => StagedDefaults.DrainPages;
            set => StagedDefaults.DrainPages = value;
        }

        protected readonly StagedTreeCoordinator _stagedCoordinator;

        internal virtual OuterIdleNotifier? IdleNotifierForTests => null;

        internal OuterInputPlan? OuterPlanForTests => _stagedCoordinator.OuterPlan;

        internal StagedTreeCoordinator CoordinatorForTests => _stagedCoordinator;

        // Per-instance test overrides (null falls back to the static defaults above)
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

        /// <summary>
        /// Number of staged temporary tree swaps performed, for tests.
        /// </summary>
        internal long StagedSwapsCount => _stagedCoordinator.StagedSwapsCount;

        /// <summary>
        /// Number of times direct processing contended on the main-tree lock with a staged drainer, for tests.
        /// </summary>
        internal long L1LockContentionsForTests => _stagedCoordinator.L1LockContentionsForTests;

        /// <summary>
        /// Number of times a still-pending drain channel wait was reused instead of registering a duplicate reader, for tests.
        /// </summary>
        internal long StagedChannelWaitReusesForTests => _stagedCoordinator.StagedChannelWaitReusesForTests;

        /// <summary>
        /// Number of times FinishStagedDrain entered its active drain wait loop, for tests.
        /// </summary>
        internal long FinishStagedDrainEntriesForTests => _stagedCoordinator.FinishStagedDrainEntriesForTests;

        /// <summary>
        /// Number of times a staged drainer hit full channel backpressure on output write, for tests.
        /// </summary>
        internal long ChannelWritesBlockedForTests => _stagedCoordinator.ChannelWritesBlockedForTests;

        /// <summary>
        /// True when the main-tree lock is currently unlocked and available, for tests.
        /// </summary>
        internal bool L1LockAvailableForTests => _stagedCoordinator.L1LockAvailableForTests;

        /// <summary>
        /// Whether any deferred or staged rows remain pending, for tests.
        /// </summary>
        internal bool HasDeferredRows => _stagedCoordinator.HasDeferredRows;

        /// <summary>
        /// Whether the given side is currently escalated to Tier-3 staging, for tests.
        /// </summary>
        internal bool IsStagedActiveForTests(int side) => _stagedCoordinator.IsStagedActive(side);

        /// <summary>
        /// Whether the given side's primary flush heuristic has signaled escalation, for tests.
        /// </summary>
        internal bool ShouldEscalateForTests(int side) => _stagedCoordinator.ShouldEscalate(side);

        /// <summary>
        /// Whether the given side currently has an active staged background drain, for tests.
        /// </summary>
        internal bool IsStagedDrainingForTests(int side) => _stagedCoordinator.IsStagedDraining(side);

        /// <summary>
        /// Whether the given side is currently in Tier-2 deferred buffering mode, for tests.
        /// </summary>
        internal bool IsBufferingForTests(int side) => _stagedCoordinator.IsBuffering(side);

        /// <summary>
        /// Total primary tree cache misses recorded for the given side, for tests.
        /// </summary>
        internal long PrimaryCacheMissesForTests(int side) => (side == 0 ? _leftTree?.CacheMisses : _rightTree?.CacheMisses) ?? 0;

        /// <summary>
        /// Called when direct processing contends on the main-tree lock with a staged drainer, for tests.
        /// </summary>
        internal Action? L1LockContendedHookForTests
        {
            get => _stagedCoordinator.L1LockContendedHookForTests;
            set => _stagedCoordinator.L1LockContendedHookForTests = value;
        }

        /// <summary>
        /// Called when waiting on active staged drain channels, for tests.
        /// </summary>
        internal Action? WaitDrainChannelHookForTests
        {
            get => _stagedCoordinator.WaitDrainChannelHookForTests;
            set => _stagedCoordinator.WaitDrainChannelHookForTests = value;
        }

        /// <summary>
        /// Called when a staged drainer hits full channel backpressure before awaiting WriteAsync, for tests.
        /// </summary>
        internal Action? ChannelWriteBlockedHookForTests
        {
            get => _stagedCoordinator.ChannelWriteBlockedHookForTests;
            set => _stagedCoordinator.ChannelWriteBlockedHookForTests = value;
        }

        /// <summary>
        /// Called at the start of processing a pre-sorted staged chunk in the background drainer, for tests.
        /// </summary>
        internal Action<int>? StagedDrainChunkHookForTests
        {
            get => _stagedCoordinator.StagedDrainChunkHookForTests;
            set => _stagedCoordinator.StagedDrainChunkHookForTests = value;
        }

        protected readonly Func<EventBatchData, int, EventBatchData, int, bool>? _postCondition;
        private readonly DataValueContainer _dataValueContainer;
        private const int MaxRowSize = 100;
        private const int joinWeightsByteSize = 8;
        private readonly int _leftInputColumnCount;
        private readonly int _rightInputColumnCount;
        private ColumnRowReference[] _columnRowReferences = Array.Empty<ColumnRowReference>();
        private JoinWeights[] _insertValues = Array.Empty<JoinWeights>();

        private readonly List<Column> _leftColumnScratch = new List<Column>();
        private readonly List<Column> _rightColumnScratch = new List<Column>();
        private PrimitiveList<int>? _leafIndicesToCopy;
        private PrimitiveList<int>? _targetPositions;
        private bool _currentBatchPreSorted;
        private bool _primaryTrackWasBuffering;
        private bool _primaryTrackHitByteCeiling;
        private long _primaryTrackMissesBefore;
        private bool _leftScratchOwned;
        private bool _rightScratchOwned;

#if DEBUG_WRITE
        // Debug data
        private StreamWriter? allInput;
        private StreamWriter? leftInput;
        private StreamWriter? rightInput;
        private StreamWriter? allOutput;
        private bool _debugFileOpened;
#endif

        internal static ColumnBulkMergeJoin Create(
            MergeJoinRelation mergeJoinRelation,
            FunctionsRegister functionsRegister,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions,
            TimeProvider? timeProvider = null,
            Func<ControlTargetLease, TriggerEvent, CancellationToken, Task<bool>>? idleSendFunc = null)
        {
            if (OuterInputPlan.IsOuterJoinType(mergeJoinRelation.Type))
            {
                return new OuterColumnBulkMergeJoin(
                    mergeJoinRelation,
                    functionsRegister,
                    executionDataflowBlockOptions,
                    OuterInputPlan.ForMergeJoin(mergeJoinRelation.Type),
                    timeProvider,
                    idleSendFunc);
            }
            return new InnerColumnBulkMergeJoin(mergeJoinRelation, functionsRegister, executionDataflowBlockOptions);
        }

        protected ColumnBulkMergeJoin(
            MergeJoinRelation mergeJoinRelation,
            FunctionsRegister functionsRegister,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions)
            : this(mergeJoinRelation, functionsRegister, executionDataflowBlockOptions, outerInputPlan: null, timeProvider: null)
        {
        }

        protected ColumnBulkMergeJoin(
            MergeJoinRelation mergeJoinRelation,
            FunctionsRegister functionsRegister,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions,
            OuterInputPlan? outerInputPlan,
            TimeProvider? timeProvider)
            : base(2, executionDataflowBlockOptions)
        {
            this._mergeJoinRelation = mergeJoinRelation;
            _leftInputColumnCount = mergeJoinRelation.Left.OutputLength;
            _rightInputColumnCount = mergeJoinRelation.Right.OutputLength;
            _dataValueContainer = new DataValueContainer();
            var leftColumns = GetCompareColumns(mergeJoinRelation.LeftKeys, 0);
            var rightColumns = GetCompareColumns(mergeJoinRelation.RightKeys, mergeJoinRelation.Left.OutputLength);
            _leftInsertComparer = new MergeJoinInsertComparer(leftColumns, mergeJoinRelation.Left.OutputLength);
            _rightInsertComparer = new MergeJoinInsertComparer(rightColumns, mergeJoinRelation.Right.OutputLength);
            bool isOuter = outerInputPlan != null && outerInputPlan.HasNullableInputs;
            _stagedCoordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(leftColumns, _leftInputColumnCount, "left_stg", isOuterJoinNullableSide: isOuter && outerInputPlan!.IsNullable(0)),
                    new StagedTreeInputSpec(rightColumns, _rightInputColumnCount, "right_stg", isOuterJoinNullableSide: isOuter && outerInputPlan!.IsNullable(1))
                },
                StagedDefaults,
                executionDataflowBlockOptions.TaskScheduler,
                (targetId, msg, time) => targetId == 0 ? OnRecieveLeft(msg, time) : OnRecieveRight(msg, time),
                ProcessPreSortedChunkToChannel,
                AbandonLookups,
                count => _eventsCounter!.Add(count),
                outerInputPlan: outerInputPlan,
                timeProvider: timeProvider);

            List<JoinComparisonType>? flippedComparisonTypes = null;
            if (mergeJoinRelation.ComparisonTypes != null)
            {
                flippedComparisonTypes = new List<JoinComparisonType>();
                foreach (var op in mergeJoinRelation.ComparisonTypes)
                {
                    var flipped = op switch
                    {
                        JoinComparisonType.LessThan => JoinComparisonType.GreaterThan,
                        JoinComparisonType.LessThanOrEqual => JoinComparisonType.GreaterThanOrEqual,
                        JoinComparisonType.GreaterThan => JoinComparisonType.LessThan,
                        JoinComparisonType.GreaterThanOrEqual => JoinComparisonType.LessThanOrEqual,
                        _ => JoinComparisonType.Equal
                    };
                    flippedComparisonTypes.Add(flipped);
                }
            }

            _searchLeftComparer = new MergeJoinSearchComparer(leftColumns, rightColumns, mergeJoinRelation.ComparisonTypes);
            _searchRightComparer = new MergeJoinSearchComparer(rightColumns, leftColumns, flippedComparisonTypes);

            _leftBatchSorter = new BatchSorter(_leftInsertComparer.ColumnOrder.Count);
            _rightBatchSorter = new BatchSorter(_rightInsertComparer.ColumnOrder.Count);
            _leftSortColumns = new IColumn[_leftInsertComparer.ColumnOrder.Count];
            _rightSortColumns = new IColumn[_rightInsertComparer.ColumnOrder.Count];

            (_leftOutputColumns, _leftOutputIndices) = GetOutputColumns(mergeJoinRelation, 0, mergeJoinRelation.Left.OutputLength);
            (_rightOutputColumns, _rightOutputIndices) = GetOutputColumns(mergeJoinRelation, mergeJoinRelation.Left.OutputLength, mergeJoinRelation.Right.OutputLength);

            if (mergeJoinRelation.PostJoinFilter != null)
            {
                _postCondition = ColumnBooleanCompiler.CompileTwoInputs(mergeJoinRelation.PostJoinFilter, functionsRegister, mergeJoinRelation.Left.OutputLength);
            }
        }

        private static (List<int> incomingIndices, List<int> outgoingIndex) GetOutputColumns(MergeJoinRelation mergeJoinRelation, int relative, int maxSize)
        {
            List<int> columns = new List<int>();
            List<int> outgoingIndices = new List<int>();
            if (mergeJoinRelation.EmitSet)
            {
                for (int i = 0; i < mergeJoinRelation.Emit.Count; i++)
                {
                    var index = mergeJoinRelation.Emit[i];
                    if (index >= relative)
                    {
                        index = index - relative;
                        if (index < maxSize)
                        {
                            columns.Add(index);
                            outgoingIndices.Add(i);
                        }
                    }

                }
            }
            else
            {
                for (int i = 0; i < mergeJoinRelation.OutputLength - relative; i++)
                {
                    if (i < maxSize)
                    {
                        columns.Add(i);
                        outgoingIndices.Add(i + relative);
                    }
                }
            }
            return (columns, outgoingIndices);
        }

        private static List<int> GetCompareColumns(List<FieldReference> fieldReferences, int relativeIndex)
        {
            List<int> keys = new List<int>();
            for (int i = 0; i < fieldReferences.Count; i++)
            {
                if (fieldReferences[i] is DirectFieldReference directFieldReference &&
                    directFieldReference.ReferenceSegment is StructReferenceSegment structReferenceSegment)
                {
                    if (structReferenceSegment.Child != null)
                    {
                        throw new NotSupportedException("Nested struct join keys are not supported in ColumnBulkMergeJoin. Use a projection to flatten nested keys before the join.");
                    }
                    keys.Add(structReferenceSegment.Field - relativeIndex);
                }
                else
                {
                    throw new NotImplementedException("Merge join can only have keys that use struct reference segments at this time");
                }
            }
            return keys;
        }

        public override string DisplayName => "Merge Join Bulk";

        public override Task Compact()
        {
            return Task.CompletedTask;
        }

        public override Task DeleteAsync()
        {
            return Task.CompletedTask;
        }

        public override async Task OnCheckpoint()
        {
            Debug.Assert(_leftTree != null);
            Debug.Assert(_rightTree != null);

            _stagedCoordinator.EnsureFlushedForCheckpoint("Deferred join data pending at checkpoint, OnCheckpointFlush should have flushed it.");

            ReleaseNativeScratch();

            await _leftTree.Commit();
            await _rightTree.Commit();

#if DEBUG_WRITE
            allInput!.WriteLine("Checkpoint");
            allInput.Flush();
            allOutput!.WriteLine("Checkpoint");
            allOutput!.Flush();
#endif
        }

#if DEBUG_WRITE
        protected void WriteDebugReceiveInput(int targetId, StreamEventBatch msg)
        {
            allInput!.WriteLine("New batch");
            var debugEvents = msg.DebugEvents;
            foreach (var e in debugEvents)
            {
                allInput!.WriteLine($"{targetId}, {e.Weight} {e.ToJson()}");
            }
            if (targetId == 0)
            {
                foreach (var e in debugEvents)
                {
                    leftInput!.WriteLine($"{e.Weight} {e.ToJson()}");
                }
                leftInput!.Flush();
            }
            else
            {
                foreach (var e in debugEvents)
                {
                    rightInput!.WriteLine($"{e.Weight} {e.ToJson()}");
                }
                rightInput!.Flush();
            }
            allInput.WriteLine("End batch");
            allInput!.Flush();
        }
#endif

        public override IAsyncEnumerable<StreamEventBatch> OnRecieve(int targetId, StreamEventBatch msg, long time)
        {
            Debug.Assert(_eventsProcessed != null, nameof(_eventsProcessed));

#if DEBUG_WRITE
            WriteDebugReceiveInput(targetId, msg);
#endif

            _eventsProcessed.Add(msg.Data.Weights.Count);
            if (_stagedCoordinator.TryRoute(targetId, msg, time, out var routed))
            {
                return routed;
            }
            return targetId == 0 ? OnRecieveLeft(msg, time) : OnRecieveRight(msg, time);
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnWatermark(Watermark watermark)
        {
            return _stagedCoordinator.OnWatermark();
        }

        // Checkpoints arrive independently of watermarks, keep buffering latched
        protected override IAsyncEnumerable<StreamEventBatch> OnCheckpointFlush()
        {
            return _stagedCoordinator.FlushAll();
        }

        // Buffered data must be visible to the loop before it can settle
        protected override IAsyncEnumerable<StreamEventBatch> OnLockingEventPrepare()
        {
            return _stagedCoordinator.FlushAll();
        }

        private async Task ProcessPreSortedChunkToChannel(int targetId, EventBatchWeighted chunk, StagedDrainWriter writer)
        {
            if (chunk.Weights.Count == 0)
            {
                return;
            }
            _currentBatchPreSorted = true;
            var savedInserter = targetId == 0 ? _leftInserter : _rightInserter;
            if (targetId == 0)
            {
                _leftInserter = _stagedLeftInserter ??=
                    ((IBPlusTreePrefetchBulkInserter<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>)savedInserter!).CreateLeafPrefetchWrapper();
            }
            else
            {
                _rightInserter = _stagedRightInserter ??=
                    ((IBPlusTreePrefetchBulkInserter<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>)savedInserter!).CreateLeafPrefetchWrapper();
            }
            try
            {
                var msg = new StreamEventBatch(chunk);
                var stream = targetId == 0
                    ? OnRecieveLeft(msg, 0)
                    : OnRecieveRight(msg, 0);
                await foreach (var part in stream)
                {
                    await writer.WriteAsync(part);
                }
            }
            finally
            {
                if (targetId == 0)
                {
                    _leftInserter = savedInserter;
                }
                else
                {
                    _rightInserter = savedInserter;
                }
                _currentBatchPreSorted = false;
            }
        }

        private void BeginPrimaryBatch(int side)
        {
            if (!_currentBatchPreSorted && _stagedCoordinator.IsStagedEnabled)
            {
                _primaryTrackWasBuffering = _stagedCoordinator.IsBuffering(side);
                _primaryTrackHitByteCeiling = _stagedCoordinator.TakeNextFlushHitByteCeiling(side);
                _primaryTrackMissesBefore = _primaryTrackWasBuffering
                    ? (side == 0 ? _leftTree!.CacheMisses : _rightTree!.CacheMisses)
                    : 0;
            }
            else
            {
                _primaryTrackWasBuffering = false;
                _primaryTrackHitByteCeiling = false;
                _primaryTrackMissesBefore = 0;
            }
        }

        private void EndPrimaryBatch(int side, int keyLength, int leafHits)
        {
            if (!_currentBatchPreSorted)
            {
                long missesDelta = _primaryTrackWasBuffering
                    ? (side == 0 ? _leftTree!.CacheMisses : _rightTree!.CacheMisses) - _primaryTrackMissesBefore
                    : 0;
                _stagedCoordinator.RecordPrimaryBatch(side, keyLength, leafHits, missesDelta, _primaryTrackWasBuffering, _primaryTrackHitByteCeiling);
            }
        }

        private void AbandonLookups()
        {
            _leftSearcher?.Dispose();
            _rightSearcher?.Dispose();
            if (_columnRowReferences.Length > 0)
            {
                Array.Clear(_columnRowReferences);
            }
            if (_leftScratchOwned)
            {
                for (int i = 0; i < _leftColumnScratch.Count; i++)
                {
                    _leftColumnScratch[i].Dispose();
                }
                _leftScratchOwned = false;
            }
            _leftColumnScratch.Clear();
            if (_rightScratchOwned)
            {
                for (int i = 0; i < _rightColumnScratch.Count; i++)
                {
                    _rightColumnScratch[i].Dispose();
                }
                _rightScratchOwned = false;
            }
            _rightColumnScratch.Clear();
        }

        protected async ValueTask DisposeMergeJoinStateOnlyAsync()
        {
            await _stagedCoordinator.DisposeAsync();
            ReleaseNativeScratch();
#if DEBUG_WRITE
            allInput?.Dispose();
            allInput = null;
            leftInput?.Dispose();
            leftInput = null;
            rightInput?.Dispose();
            rightInput = null;
            allOutput?.Dispose();
            allOutput = null;
#endif
        }

        public override async ValueTask DisposeAsync()
        {
            await DisposeMergeJoinStateOnlyAsync();
            await base.DisposeAsync();
        }

        // Frees the native scratch, the next batch recreates it
        private void ReleaseNativeScratch()
        {
            _leafIndicesToCopy?.Dispose();
            _leafIndicesToCopy = null;
            _targetPositions?.Dispose();
            _targetPositions = null;
        }

        private void CopyCollectedIndices(
            List<Column> columns,
            List<int> outputColumns,
            EventBatchData leafData,
            PrimitiveList<int> leafIndicesToCopy,
            PrimitiveList<int> targetPositions)
        {
            if (leafIndicesToCopy.Count == 0) return;

            if (columns.Count == 0)
            {
                leafIndicesToCopy.Clear();
                return;
            }

            int count = leafIndicesToCopy.Count;
            int initialCount = columns[0].Count;

            targetPositions.Clear();
            targetPositions.EnsureCapacity(count);
            for (int i = 0; i < count; i++)
            {
                targetPositions.Add(initialCount);
            }

            ReadOnlySpan<int> sortedLookupSpan = leafIndicesToCopy.Span;
            ReadOnlySpan<int> targetPositionsSpan = targetPositions.Span;

            for (int z = 0; z < columns.Count; z++)
            {
                columns[z].InsertFrom(
                    leafData.Columns[outputColumns[z]],
                    in sortedLookupSpan,
                    in targetPositionsSpan,
                    ColumnWithOffset.NullValueIndex);
            }

            leafIndicesToCopy.Clear();
        }

        protected async IAsyncEnumerable<StreamEventBatch> OnRecieveLeft(StreamEventBatch msg, long time)
        {
            Debug.Assert(_leftTree != null);
            Debug.Assert(_rightTree != null);
            Debug.Assert(_eventsCounter != null);
            Debug.Assert(_leftInserter != null);
            Debug.Assert(_rightSearcher != null);

            var memoryManager = MemoryAllocator;

            int keyLength = msg.Data.Weights.Count;

            if (keyLength == 0)
            {
                yield break;
            }

            BeginPrimaryBatch(0);

            List<Column> rightColumns = _rightColumnScratch;
            rightColumns.Clear();
            PrimitiveList<int> foundOffsets = new PrimitiveList<int>(memoryManager, keyLength);
            PrimitiveList<int> weights = new PrimitiveList<int>(memoryManager, keyLength);
            PrimitiveList<uint> iterations = new PrimitiveList<uint>(memoryManager, keyLength);

            PrimitiveList<int> leafIndicesToCopy = _leafIndicesToCopy ??= new PrimitiveList<int>(memoryManager, keyLength);
            PrimitiveList<int> targetPositions = _targetPositions ??= new PrimitiveList<int>(memoryManager, keyLength);
            leafIndicesToCopy.Clear();

            _rightScratchOwned = true;
            for (int i = 0; i < _rightOutputColumns.Count; i++)
            {
                rightColumns.Add(Column.Create(memoryManager));
            }

            var batchSize = msg.Data.EventBatchData.GetByteSize() + (keyLength * joinWeightsByteSize);

            if (_columnRowReferences.Length < keyLength)
            {
                _columnRowReferences = new ColumnRowReference[keyLength];
            }

            if (_insertValues.Length < keyLength)
            {
                _insertValues = new JoinWeights[keyLength];
            }

            for (int i = 0; i < keyLength; i++)
            {
                _columnRowReferences[i] = new ColumnRowReference()
                {
                    referenceBatch = msg.Data.EventBatchData,
                    RowIndex = i
                };
                _insertValues[i] = new JoinWeights()
                {
                    weight = msg.Data.Weights[i],
                    joinWeight = 0
                };
            }

            var sortedIndices = _currentBatchPreSorted
                ? PreparePreSorted(keyLength)
                : SortBatch(msg.Data.EventBatchData, keyLength, _leftInsertComparer, _leftBatchSorter, _leftSortColumns);

            await _rightSearcher.Start(_columnRowReferences, keyLength, sortedIndices);

            bool emitLeftAlways = _mergeJoinRelation.Type == JoinType.Left || _mergeJoinRelation.Type == JoinType.Outer;
            int leafTransitionsCount = 0;
            while (await _rightSearcher.MoveNextLeaf())
            {
                leafTransitionsCount++;
                var leafNode = _rightSearcher.CurrentLeaf;
                bool pageUpdated = false;
                leafNode.EnterWriteLock();
                try
                {
                    var pageKeyStorage = leafNode.keys;
                    var pageValues = leafNode.values;

                    var results = _rightSearcher.CurrentResults;
                    for (int r = 0; r < results.Count; r++)
                    {
                        var result = results[r];
                        var keyIndex = result.KeyIndex;
                        int weight = msg.Data.Weights[keyIndex];

                        int lowerBound = result.LowerBound < 0 ? ~result.LowerBound : result.LowerBound;
                        int upperBound = result.UpperBound;

                        for (int k = lowerBound; k <= upperBound; k++)
                        {
                            if (_postCondition != null && !_postCondition(_columnRowReferences[keyIndex].referenceBatch, _columnRowReferences[keyIndex].RowIndex, pageKeyStorage._data, k))
                            {
                                continue;
                            }

                            var joinStorageValue = pageValues.Get(k);
                            int outWeight = joinStorageValue.weight * weight;
                            _insertValues[keyIndex].joinWeight += outWeight;

                            if (_mergeJoinRelation.Type != JoinType.LeftMark)
                            {
                                leafIndicesToCopy.Add(k);
                                foundOffsets.Add(keyIndex);
                                iterations.Add(msg.Data.Iterations[keyIndex]);
                                weights.Add(outWeight);

                                if (_mergeJoinRelation.Type == JoinType.Right || _mergeJoinRelation.Type == JoinType.Outer)
                                {
                                    pageUpdated = true;
                                    if (joinStorageValue.joinWeight == 0)
                                    {
                                        leafIndicesToCopy.Add(k);
                                        foundOffsets.Add(ColumnWithOffset.NullValueIndex);
                                        weights.Add(-joinStorageValue.weight);
                                        iterations.Add(msg.Data.Iterations[keyIndex]);
                                    }

                                    joinStorageValue.joinWeight += outWeight;

                                    if (joinStorageValue.joinWeight == 0)
                                    {
                                        leafIndicesToCopy.Add(k);
                                        foundOffsets.Add(ColumnWithOffset.NullValueIndex);
                                        weights.Add(joinStorageValue.weight);
                                        iterations.Add(msg.Data.Iterations[keyIndex]);
                                    }

                                    pageValues.Update(k, joinStorageValue);
                                }
                            }
                        }
                    }

                    if (_mergeJoinRelation.Type != JoinType.LeftMark)
                    {
                        CopyCollectedIndices(rightColumns, _rightOutputColumns, pageKeyStorage._data, leafIndicesToCopy, targetPositions);
                    }
                }
                finally
                {
                    leafNode.ExitWriteLock();
                }

                // We output when a leaf is done
                if (_mergeJoinRelation.Type != JoinType.LeftMark && foundOffsets.Count >= MaxRowSize)
                {
                    var outputBatch = BuildOutputBatch(msg, foundOffsets, weights, iterations, null, rightColumns, true);
                    if (!_currentBatchPreSorted)
                    {
                        _eventsCounter.Add(outputBatch.Data.Weights.Count);
                    }
                    yield return outputBatch;
                    ResetOutputLists(ref foundOffsets, ref weights, ref iterations, null, rightColumns);
                }

                if (pageUpdated)
                {
                    var bTree = (BPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>)_rightTree;
                    var isFull = bTree.m_stateClient.AddOrUpdate(leafNode.Id, leafNode);
                    if (isFull)
                    {
                        await bTree.m_stateClient.WaitForNotFullAsync();
                    }
                }
            }

            if (_mergeJoinRelation.Type == JoinType.LeftMark)
            {
                for (int i = 0; i < keyLength; i++)
                {
                    var mark = _insertValues[i].joinWeight != 0;
                    foundOffsets.Add(i);
                    iterations.Add(msg.Data.Iterations[i]);
                    weights.Add(msg.Data.Weights[i]);
                    rightColumns[0].Add(mark ? BoolValue.True : BoolValue.False);
                }

                if (foundOffsets.Count > 0)
                {
                    var outputBatch = BuildOutputBatch(msg, foundOffsets, weights, iterations, null, rightColumns, true);
                    if (!_currentBatchPreSorted)
                    {
                        _eventsCounter.Add(outputBatch.Data.Weights.Count);
                    }
                    yield return outputBatch;
                }
                else
                {
                    for (int z = 0; z < rightColumns.Count; z++)
                    {
                        rightColumns[z].Dispose();
                    }
                    _rightScratchOwned = false;
                    rightColumns.Clear();
                    foundOffsets.Dispose();
                    weights.Dispose();
                    iterations.Dispose();
                }
            }
            else
            {
                if (emitLeftAlways)
                {
                    for (int i = 0; i < keyLength; i++)
                    {
                        if (_insertValues[i].joinWeight == 0)
                        {
                            foundOffsets.Add(i);
                            iterations.Add(msg.Data.Iterations[i]);
                            weights.Add(msg.Data.Weights[i]);
                            for (int z = 0; z < rightColumns.Count; z++)
                            {
                                rightColumns[z].Add(NullValue.Instance);
                            }

                            if (foundOffsets.Count >= MaxRowSize)
                            {
                                var outputBatch = BuildOutputBatch(msg, foundOffsets, weights, iterations, null, rightColumns, true);
                                if (!_currentBatchPreSorted)
                                {
                                    _eventsCounter.Add(outputBatch.Data.Weights.Count);
                                }
                                yield return outputBatch;
                                ResetOutputLists(ref foundOffsets, ref weights, ref iterations, null, rightColumns);
                            }
                        }
                    }
                }

                if (foundOffsets.Count > 0)
                {
                    var outputBatch = BuildOutputBatch(msg, foundOffsets, weights, iterations, null, rightColumns, true);
                    if (!_currentBatchPreSorted)
                    {
                        _eventsCounter.Add(outputBatch.Data.Weights.Count);
                    }
                    yield return outputBatch;
                }
                else
                {
                    for (int z = 0; z < rightColumns.Count; z++)
                    {
                        rightColumns[z].Dispose();
                    }
                    _rightScratchOwned = false;
                    rightColumns.Clear();
                    foundOffsets.Dispose();
                    weights.Dispose();
                    iterations.Dispose();
                }
            }

            await _leftInserter.ApplyBatch(_columnRowReferences, _insertValues, keyLength, sortedIndices, _duplicatesTagBuffer, new JoinWeightsMutator(_leftInputColumnCount), batchSize);

            // Drop the batch references so the pooled array does not keep old batches alive
            Array.Clear(_columnRowReferences, 0, keyLength);

            EndPrimaryBatch(0, keyLength, _leftInserter.LeafHitCount);
        }

        protected async IAsyncEnumerable<StreamEventBatch> OnRecieveRight(StreamEventBatch msg, long time)
        {
            Debug.Assert(_leftTree != null);
            Debug.Assert(_rightTree != null);
            Debug.Assert(_eventsCounter != null);
            Debug.Assert(_rightInserter != null);
            Debug.Assert(_leftSearcher != null);

            var memoryManager = MemoryAllocator;

            int keyLength = msg.Data.Weights.Count;

            if (keyLength == 0)
            {
                yield break;
            }

            BeginPrimaryBatch(1);

            List<Column> leftColumns = _leftColumnScratch;
            leftColumns.Clear();
            PrimitiveList<int> foundOffsets = new PrimitiveList<int>(memoryManager, keyLength);
            PrimitiveList<int> weights = new PrimitiveList<int>(memoryManager, keyLength);
            PrimitiveList<uint> iterations = new PrimitiveList<uint>(memoryManager, keyLength);

            PrimitiveList<int> leafIndicesToCopy = _leafIndicesToCopy ??= new PrimitiveList<int>(memoryManager, keyLength);
            PrimitiveList<int> targetPositions = _targetPositions ??= new PrimitiveList<int>(memoryManager, keyLength);
            leafIndicesToCopy.Clear();

            _leftScratchOwned = true;
            for (int i = 0; i < _leftOutputColumns.Count; i++)
            {
                leftColumns.Add(Column.Create(memoryManager));
            }

            bool isLeftMark = _mergeJoinRelation.Type == JoinType.LeftMark;
            List<Column> rightColumns = _rightColumnScratch;
            rightColumns.Clear();
            if (isLeftMark)
            {
                _rightScratchOwned = true;
                for (int i = 0; i < _rightOutputColumns.Count; i++)
                {
                    rightColumns.Add(Column.Create(memoryManager));
                }
            }

            var batchSize = msg.Data.EventBatchData.GetByteSize() + (keyLength * joinWeightsByteSize);

            if (_columnRowReferences.Length < keyLength)
            {
                _columnRowReferences = new ColumnRowReference[keyLength];
            }

            if (_insertValues.Length < keyLength)
            {
                _insertValues = new JoinWeights[keyLength];
            }

            for (int i = 0; i < keyLength; i++)
            {
                _columnRowReferences[i] = new ColumnRowReference()
                {
                    referenceBatch = msg.Data.EventBatchData,
                    RowIndex = i
                };
                _insertValues[i] = new JoinWeights()
                {
                    weight = msg.Data.Weights[i],
                    joinWeight = 0
                };
            }

            var sortedIndices = _currentBatchPreSorted
                ? PreparePreSorted(keyLength)
                : SortBatch(msg.Data.EventBatchData, keyLength, _rightInsertComparer, _rightBatchSorter, _rightSortColumns);

            await _leftSearcher.Start(_columnRowReferences, keyLength, sortedIndices);

            bool emitRightAlways = _mergeJoinRelation.Type == JoinType.Right || _mergeJoinRelation.Type == JoinType.Outer;
            while (await _leftSearcher.MoveNextLeaf())
            {
                var leafNode = _leftSearcher.CurrentLeaf;
                bool pageUpdated = false;
                leafNode.EnterWriteLock();
                try
                {
                    var pageKeyStorage = leafNode.keys;
                    var pageValues = leafNode.values;

                    var results = _leftSearcher.CurrentResults;
                    for (int r = 0; r < results.Count; r++)
                    {
                        var result = results[r];
                        var keyIndex = result.KeyIndex;
                        int weight = msg.Data.Weights[keyIndex];

                        int lowerBound = result.LowerBound < 0 ? ~result.LowerBound : result.LowerBound;
                        int upperBound = result.UpperBound;

                        for (int k = lowerBound; k <= upperBound; k++)
                        {
                            if (_postCondition != null && !_postCondition(pageKeyStorage._data, k, _columnRowReferences[keyIndex].referenceBatch, _columnRowReferences[keyIndex].RowIndex))
                            {
                                continue;
                            }

                            var joinStorageValue = pageValues.Get(k);
                            int outWeight = joinStorageValue.weight * weight;
                            _insertValues[keyIndex].joinWeight += outWeight;

                            if (isLeftMark)
                            {
                                pageUpdated = true;
                                var oldJoinWeight = joinStorageValue.joinWeight;
                                var newJoinWeight = oldJoinWeight + outWeight;

                                if (oldJoinWeight == 0 && newJoinWeight != 0)
                                {
                                    // Transition 0 -> non-zero: false -> true
                                    leafIndicesToCopy.Add(k);
                                    foundOffsets.Add(keyIndex);
                                    weights.Add(-joinStorageValue.weight);
                                    iterations.Add(msg.Data.Iterations[keyIndex]);
                                    rightColumns[0].Add(BoolValue.False);

                                    leafIndicesToCopy.Add(k);
                                    foundOffsets.Add(keyIndex);
                                    weights.Add(joinStorageValue.weight);
                                    iterations.Add(msg.Data.Iterations[keyIndex]);
                                    rightColumns[0].Add(BoolValue.True);
                                }
                                else if (oldJoinWeight != 0 && newJoinWeight == 0)
                                {
                                    // Transition non-zero -> 0: true -> false
                                    leafIndicesToCopy.Add(k);
                                    foundOffsets.Add(keyIndex);
                                    weights.Add(-joinStorageValue.weight);
                                    iterations.Add(msg.Data.Iterations[keyIndex]);
                                    rightColumns[0].Add(BoolValue.True);

                                    leafIndicesToCopy.Add(k);
                                    foundOffsets.Add(keyIndex);
                                    weights.Add(joinStorageValue.weight);
                                    iterations.Add(msg.Data.Iterations[keyIndex]);
                                    rightColumns[0].Add(BoolValue.False);
                                }

                                joinStorageValue.joinWeight = newJoinWeight;
                                pageValues.Update(k, joinStorageValue);
                            }
                            else
                            {
                                leafIndicesToCopy.Add(k);
                                foundOffsets.Add(keyIndex);
                                iterations.Add(msg.Data.Iterations[keyIndex]);
                                weights.Add(outWeight);

                                if (_mergeJoinRelation.Type == JoinType.Left || _mergeJoinRelation.Type == JoinType.Outer)
                                {
                                    pageUpdated = true;
                                    if (joinStorageValue.joinWeight == 0)
                                    {
                                        leafIndicesToCopy.Add(k);
                                        foundOffsets.Add(ColumnWithOffset.NullValueIndex);
                                        weights.Add(-joinStorageValue.weight);
                                        iterations.Add(msg.Data.Iterations[keyIndex]);
                                    }

                                    joinStorageValue.joinWeight += outWeight;

                                    if (joinStorageValue.joinWeight == 0)
                                    {
                                        leafIndicesToCopy.Add(k);
                                        foundOffsets.Add(ColumnWithOffset.NullValueIndex);
                                        weights.Add(joinStorageValue.weight);
                                        iterations.Add(msg.Data.Iterations[keyIndex]);
                                    }

                                    pageValues.Update(k, joinStorageValue);
                                }
                            }
                        }
                    }

                    CopyCollectedIndices(leftColumns, _leftOutputColumns, pageKeyStorage._data, leafIndicesToCopy, targetPositions);
                }
                finally
                {
                    leafNode.ExitWriteLock();
                }

                // We output when a leaf is done, matching OnRecieveLeft
                if (foundOffsets.Count >= MaxRowSize)
                {
                    var outputBatch = BuildOutputBatch(msg, foundOffsets, weights, iterations, leftColumns, isLeftMark ? rightColumns : null, false);
                    if (!_currentBatchPreSorted)
                    {
                        _eventsCounter.Add(outputBatch.Data.Weights.Count);
                    }
                    yield return outputBatch;
                    ResetOutputLists(ref foundOffsets, ref weights, ref iterations, leftColumns, isLeftMark ? rightColumns : null);
                }

                if (pageUpdated)
                {
                    var bTree = (BPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>)_leftTree;
                    var isFull = bTree.m_stateClient.AddOrUpdate(leafNode.Id, leafNode);
                    if (isFull)
                    {
                        await bTree.m_stateClient.WaitForNotFullAsync();
                    }
                }
            }

            if (emitRightAlways)
            {
                for (int i = 0; i < keyLength; i++)
                {
                    if (_insertValues[i].joinWeight == 0)
                    {
                        foundOffsets.Add(i);
                        iterations.Add(msg.Data.Iterations[i]);
                        weights.Add(msg.Data.Weights[i]);
                        for (int z = 0; z < leftColumns.Count; z++)
                        {
                            leftColumns[z].Add(NullValue.Instance);
                        }

                        if (foundOffsets.Count >= MaxRowSize)
                        {
                            var outputBatch = BuildOutputBatch(msg, foundOffsets, weights, iterations, leftColumns, null, false);
                            if (!_currentBatchPreSorted)
                            {
                                _eventsCounter.Add(outputBatch.Data.Weights.Count);
                            }
                            yield return outputBatch;
                            ResetOutputLists(ref foundOffsets, ref weights, ref iterations, leftColumns, null);
                        }
                    }
                }
            }

            if (foundOffsets.Count > 0)
            {
                var outputBatch = BuildOutputBatch(msg, foundOffsets, weights, iterations, leftColumns, isLeftMark ? rightColumns : null, false);
                if (!_currentBatchPreSorted)
                {
                    _eventsCounter.Add(outputBatch.Data.Weights.Count);
                }
                yield return outputBatch;
            }
            else
            {
                for (int z = 0; z < leftColumns.Count; z++)
                {
                    leftColumns[z].Dispose();
                }
                _leftScratchOwned = false;
                leftColumns.Clear();
                if (isLeftMark)
                {
                    for (int z = 0; z < rightColumns.Count; z++)
                    {
                        rightColumns[z].Dispose();
                    }
                    _rightScratchOwned = false;
                    rightColumns.Clear();
                }
                foundOffsets.Dispose();
                weights.Dispose();
                iterations.Dispose();
            }

            await _rightInserter.ApplyBatch(_columnRowReferences, _insertValues, keyLength, sortedIndices, _duplicatesTagBuffer, new JoinWeightsMutator(_rightInputColumnCount), batchSize);

            // Drop the batch references so the pooled array does not keep old batches alive
            Array.Clear(_columnRowReferences, 0, keyLength);

            EndPrimaryBatch(1, keyLength, _rightInserter.LeafHitCount);
        }

        private StreamEventBatch BuildOutputBatch(StreamEventBatch msg, PrimitiveList<int> foundOffsets, PrimitiveList<int> weights, PrimitiveList<uint> iterations, List<Column>? leftColumns, List<Column>? rightColumns, bool isLeft)
        {
            IColumn[] outputColumns = new IColumn[_leftOutputColumns.Count + _rightOutputColumns.Count];
            bool shouldDisposeOffsets = true;
            if (isLeft)
            {
                if (_leftOutputColumns.Count > 0)
                {
                    for (int i = 0; i < _leftOutputColumns.Count; i++)
                    {
                        outputColumns[_leftOutputIndices[i]] = ColumnWithOffset.CreateFlattened(msg.Data.EventBatchData.Columns[_leftOutputColumns[i]], foundOffsets, MemoryAllocator, out var usedOffset);
                        if (usedOffset)
                        {
                            shouldDisposeOffsets = false;
                        }
                    }
                }
                Debug.Assert(rightColumns != null);
                for (int i = 0; i < rightColumns.Count; i++)
                {
                    outputColumns[_rightOutputIndices[i]] = rightColumns[i];
                }
            }
            else
            {
                Debug.Assert(leftColumns != null);
                for (int i = 0; i < leftColumns.Count; i++)
                {
                    outputColumns[_leftOutputIndices[i]] = leftColumns[i];
                }
                if (_mergeJoinRelation.Type == JoinType.LeftMark)
                {
                    Debug.Assert(rightColumns != null);
                    for (int i = 0; i < rightColumns.Count; i++)
                    {
                        outputColumns[_rightOutputIndices[i]] = rightColumns[i];
                    }
                }
                else if (_rightOutputColumns.Count > 0)
                {
                    for (int i = 0; i < _rightOutputColumns.Count; i++)
                    {
                        outputColumns[_rightOutputIndices[i]] = ColumnWithOffset.CreateFlattened(msg.Data.EventBatchData.Columns[_rightOutputColumns[i]], foundOffsets, MemoryAllocator, out var usedOffset);
                        if (usedOffset)
                        {
                            shouldDisposeOffsets = false;
                        }
                    }
                }
            }
            if (shouldDisposeOffsets)
            {
                foundOffsets.Dispose();
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(outputColumns)));
            if (isLeft)
            {
                _rightScratchOwned = false;
            }
            else
            {
                _leftScratchOwned = false;
                if (_mergeJoinRelation.Type == JoinType.LeftMark)
                {
                    _rightScratchOwned = false;
                }
            }

#if DEBUG_WRITE
            allOutput!.WriteLine("Start batch");
            foreach (var o in batch.DebugEvents)
            {
                allOutput!.WriteLine($"{o.Weight} {o.ToJson()}");
            }
            allOutput!.WriteLine("End batch");
            allOutput!.Flush();
#endif


            return batch;
        }

        private void ResetOutputLists(ref PrimitiveList<int> foundOffsets, ref PrimitiveList<int> weights, ref PrimitiveList<uint> iterations, List<Column>? leftColumns, List<Column>? rightColumns)
        {
            var memoryManager = MemoryAllocator;
            foundOffsets = new PrimitiveList<int>(memoryManager);
            weights = new PrimitiveList<int>(memoryManager);
            iterations = new PrimitiveList<uint>(memoryManager);

            if (leftColumns != null)
            {
                int count = leftColumns.Count;
                leftColumns.Clear();
                _leftScratchOwned = true;
                for (int l = 0; l < count; l++)
                {
                    leftColumns.Add(Column.Create(memoryManager));
                }
            }
            if (rightColumns != null)
            {
                int count = rightColumns.Count;
                rightColumns.Clear();
                _rightScratchOwned = true;
                for (int l = 0; l < count; l++)
                {
                    rightColumns.Add(Column.Create(memoryManager));
                }
            }
        }

        protected override async Task InitializeOrRestore(IStateManagerClient stateManagerClient)
        {
            Logger.InitializingMergeJoinOperator(StreamName, Name);

#if DEBUG_WRITE
            if (!Directory.Exists("debugwrite"))
            {
                var dir = Directory.CreateDirectory("debugwrite");
            }
            if (allInput != null)
            {
                allInput.WriteLine("Restart");
            }
            else
            {
                // Closed on dispose, a recovering stream appends
                allInput = new StreamWriter($"debugwrite/{StreamName}-{Name}.all.txt", append: _debugFileOpened);
                leftInput = new StreamWriter($"debugwrite/{StreamName}-{Name}.left.txt", append: _debugFileOpened);
                rightInput = new StreamWriter($"debugwrite/{StreamName}-{Name}.right.txt", append: _debugFileOpened);
                allOutput = new StreamWriter($"debugwrite/{StreamName}-{Name}.output.txt", append: _debugFileOpened);
                if (_debugFileOpened)
                {
                    allInput.WriteLine("Restart");
                }
                _debugFileOpened = true;
            }
#endif

            if (_eventsCounter == null)
            {
                _eventsCounter = Metrics.CreateCounter<long>("events");
            }
            if (_eventsProcessed == null)
            {
                _eventsProcessed = Metrics.CreateCounter<long>("events_processed");
            }

            // Release previous-generation drainers, searchers, and scratch before recreating per-generation resources
            await _stagedCoordinator.InitializeOrRestore(stateManagerClient, MemoryAllocator, Metrics, CancellationToken);
            ReleaseNativeScratch();

            _leftTree = await stateManagerClient.GetOrCreateTree("left",
                new BPlusTreeOptions<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>()
                {
                    Comparer = _leftInsertComparer,
                    // Its own serializer: it may hold the tree's separator layout
                    KeySerializer = new ColumnSeparatorStoreSerializer(_mergeJoinRelation.Left.OutputLength, MemoryAllocator),
                    SeparatorEligible = true,
                    ValueSerializer = new JoinWeightsSerializer(MemoryAllocator),
                    UseByteBasedPageSizes = true,
                    MemoryAllocator = MemoryAllocator
                });
            _leftInserter = _leftTree.CreateBulkInserter();
            _stagedLeftInserter = null;
            _leftSearcher = _leftTree.CreateBulkSearcher(_searchLeftComparer);
            _rightTree = await stateManagerClient.GetOrCreateTree("right",
                new BPlusTreeOptions<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>()
                {
                    Comparer = _rightInsertComparer,
                    KeySerializer = new ColumnSeparatorStoreSerializer(_mergeJoinRelation.Right.OutputLength, MemoryAllocator),
                    SeparatorEligible = true,
                    ValueSerializer = new JoinWeightsSerializer(MemoryAllocator),
                    UseByteBasedPageSizes = true,
                    MemoryAllocator = MemoryAllocator
                });
            _rightInserter = _rightTree.CreateBulkInserter();
            _stagedRightInserter = null;
            _rightSearcher = _rightTree.CreateBulkSearcher(_searchRightComparer);
            _stagedCoordinator.SetKeyRouter(0, _leftTree as IBPlusTreeKeyRouter<ColumnRowReference>);
            _stagedCoordinator.SetKeyRouter(1, _rightTree as IBPlusTreeKeyRouter<ColumnRowReference>);
        }

        private int[] SortBatch(EventBatchData batchData, int keyLength, MergeJoinInsertComparer comparer, BatchSorter batchSorter, IColumn[] sortColumns)
        {
            if (keyLength > _sortedIndicesBuffer.Length)
            {
                _sortedIndicesBuffer = new int[keyLength];
            }
            if (keyLength > _duplicatesTagBuffer.Length)
            {
                _duplicatesTagBuffer = new int[keyLength];
            }
            var order = comparer.Order;
            for (int i = 0; i < order.Length; i++)
            {
                sortColumns[i] = batchData.Columns[order[i]];
            }
            for (int i = 0; i < keyLength; i++)
            {
                _sortedIndicesBuffer[i] = i;
            }
            var indirectSpan = _sortedIndicesBuffer.AsSpan(0, keyLength);
            var tagsSpan = _duplicatesTagBuffer.AsSpan(0, keyLength);
            batchSorter.SortDataWithTags(sortColumns, ref indirectSpan, ref tagsSpan);
            return _sortedIndicesBuffer;
        }

        private int[] PreparePreSorted(int keyLength)
        {
            if (keyLength > _sortedIndicesBuffer.Length)
            {
                _sortedIndicesBuffer = new int[Math.Max(keyLength, _sortedIndicesBuffer.Length * 2)];
            }
            if (keyLength > _duplicatesTagBuffer.Length)
            {
                _duplicatesTagBuffer = new int[Math.Max(keyLength, _duplicatesTagBuffer.Length * 2)];
            }
            for (int i = 0; i < keyLength; i++)
            {
                _sortedIndicesBuffer[i] = i;
                _duplicatesTagBuffer[i] = i;
            }
            return _sortedIndicesBuffer;
        }
    }

    /// <summary>Baseline inner-only ColumnBulkMergeJoin leaf preserving untouched inner routing.</summary>
    internal sealed class InnerColumnBulkMergeJoin : ColumnBulkMergeJoin
    {
        public InnerColumnBulkMergeJoin(
            MergeJoinRelation mergeJoinRelation,
            FunctionsRegister functionsRegister,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions)
            : base(mergeJoinRelation, functionsRegister, executionDataflowBlockOptions, outerInputPlan: null, timeProvider: null)
        {
        }
    }

    /// <summary>Serial outer-join ColumnBulkMergeJoin leaf with scoped drains and idle notification.</summary>
    internal sealed class OuterColumnBulkMergeJoin : ColumnBulkMergeJoin
    {
        private readonly OuterOperatorLifecycle _lifecycle;

        internal OuterOperatorLifecycle LifecycleForTests => _lifecycle;

        public OuterColumnBulkMergeJoin(
            MergeJoinRelation mergeJoinRelation,
            FunctionsRegister functionsRegister,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions,
            OuterInputPlan outerPlan,
            TimeProvider? timeProvider = null,
            Func<ControlTargetLease, TriggerEvent, CancellationToken, Task<bool>>? idleSendFunc = null)
            : base(
                mergeJoinRelation,
                functionsRegister,
                MultipleInputBlockOptionsHelper.CloneForSerialOuter(executionDataflowBlockOptions),
                outerPlan,
                timeProvider)
        {
            _lifecycle = new OuterOperatorLifecycle(_stagedCoordinator, "ColumnBulkMergeJoin", timeProvider, idleSendFunc);
        }

        internal override OuterIdleNotifier? IdleNotifierForTests => _lifecycle.IdleNotifier;

        internal override void OnBlockReplacing(ForegroundLifetime previousLifetime)
        {
            _lifecycle.OnBlockReplacing(previousLifetime);
        }

        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient)
        {
            return _lifecycle.InitializeOrRestoreAsync(
                stateManagerClient,
                base.InitializeOrRestore,
                QuiesceCurrentForegroundAsync,
                DisposeMergeJoinStateOnlyAsync,
                () => CurrentControlTargetLease);
        }

        public override ValueTask DisposeAsync()
        {
            return _lifecycle.DisposeAsync(
                () => QuiesceCurrentForegroundAsync(),
                () => base.DisposeAsync());
        }

        public override IAsyncEnumerable<StreamEventBatch> OnRecieve(int targetId, StreamEventBatch msg, long time)
        {
            Debug.Assert(_eventsProcessed != null, nameof(_eventsProcessed));
#if DEBUG_WRITE
            WriteDebugReceiveInput(targetId, msg);
#endif
            _eventsProcessed.Add(msg.Data.Weights.Count);
            bool routedHit = _stagedCoordinator.TryRouteOuterSingle(targetId, msg, time, useSecondaries: false, out var routed);
            if (!routedHit && !_lifecycle.HasPendingIdleWork && _lifecycle.ForegroundBoundaryHookForTests == null)
            {
                return targetId == 0 ? OnRecieveLeft(msg, time) : OnRecieveRight(msg, time);
            }
            var stream = routedHit ? routed! : (targetId == 0 ? OnRecieveLeft(msg, time) : OnRecieveRight(msg, time));
            return _lifecycle.DrainAndRearm(stream, "recv");
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnInputWatermark(int targetId)
        {
            return _lifecycle.DrainAndRearm(_stagedCoordinator.OnOuterInputWatermark(targetId), "input_wm");
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnWatermark(Watermark watermark)
        {
            return _lifecycle.DrainAndRearm(_stagedCoordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), "wm");
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnCheckpointFlush()
        {
            return _lifecycle.DrainAndRearm(_stagedCoordinator.FlushAllOuterAsync(OuterDrainReason.CheckpointOrLocking), "cp_flush");
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnLockingEventPrepare()
        {
            return _lifecycle.DrainAndRearm(_stagedCoordinator.FlushAllOuterAsync(OuterDrainReason.CheckpointOrLocking), "prepare");
        }

        public override Task OnCheckpoint()
        {
            var hook = _lifecycle.ForegroundBoundaryHookForTests;
            if (hook == null)
            {
                return base.OnCheckpoint();
            }
            return OnCheckpointHookedAsync(hook);
        }

        private async Task OnCheckpointHookedAsync(Func<string, Task> hook)
        {
            await hook("cp:enter").ConfigureAwait(false);
            try
            {
                await base.OnCheckpoint().ConfigureAwait(false);
            }
            finally
            {
                await hook("cp:dispose").ConfigureAwait(false);
            }
        }

        public override IAsyncEnumerable<StreamEventBatch> OnTrigger(string name, object? state)
        {
            if (name == OuterIdleNotifier.IdleTriggerName)
            {
                return _lifecycle.HandleOuterIdleTriggerAsync(state);
            }
            return base.OnTrigger(name, state);
        }
    }
}
