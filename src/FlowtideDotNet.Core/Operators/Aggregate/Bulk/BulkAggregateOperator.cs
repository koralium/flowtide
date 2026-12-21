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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Columnar.Functions.BulkAggregations;
using FlowtideDotNet.Core.Compute.Columnar.Functions.BulkAggregations.Stateful;
using FlowtideDotNet.Core.Operators.Aggregate.Column;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Operators.Aggregate.Bulk
{
    internal class BulkAggregateOperator : UnaryVertex<StreamEventBatch>
    {
        private readonly AggregateRelation _aggregateRelation;
        private readonly FunctionsRegister _functionsRegister;

        private readonly IColumnBulkAggregation[] _measures;
        private readonly Func<EventBatchData, int, bool>?[] _measureFilters;
        private struct GroupExpressionInfo
        {
            public int GroupIndex;
            public Action<EventBatchData, int, ColumnStore.Column> Expression;
        }

        private readonly int m_groupLength;
        private List<GroupExpressionInfo>? groupExpressions;
        private int[]? m_groupDirectFields;
        // The plan says a group column is a reference
        private readonly bool _groupsHoldReferences;
        private IColumn[]? m_groupValues;
        private readonly BatchSorter _batchSorter;

        private ColumnStore.Column[]? m_temporaryStateValues;
        private EventBatchData? m_temporaryStateBatch;

        private int[] _groupedSortIndices = Array.Empty<int>();
        private int[] _duplicateTags = Array.Empty<int>();
        private int[] _groupSortLookup = Array.Empty<int>();
        private int[] _noDuplicateIndices = Array.Empty<int>();
        private bool[] _outputToTemp = Array.Empty<bool>();
        private bool[] _isDeleted = Array.Empty<bool>();
        // Scratch buffer the mutator uses to compact a group's rows to those passing a measure FILTER.
        private int[] _filterIndicesBuffer = Array.Empty<int>();
        private readonly int[][] _measureLookups;
        private ColumnRowReference[] _rowReferenceBuffer;
        private ColumnAggregateStateReference[] _rowValuesBuffer;

        private ColumnRowReference[] _watermarkRowReferences = Array.Empty<ColumnRowReference>();
        private ColumnReference[] _watermarkColumnReferences = Array.Empty<ColumnReference>();
        private int[] _watermarkIndices = Array.Empty<int>();
        private int[]? _pageStartBuffer;
        private DataValueContainer? _watermarkValueContainer;

        private int[] _tempIndices = Array.Empty<int>();
        private int[] _tempValues = Array.Empty<int>();
        private int[] _tempDuplicateTags = Array.Empty<int>();

        private readonly List<AggregateComputeRange> _computeRanges = new List<AggregateComputeRange>();

        private IBPlusTree<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer>? _tree;
        private IBPlusTreeBulkInserter<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer>? _treeBulkInserter;
        private IBPlusTreeBulkInserter<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer>? _stagedTreeBulkInserter;
        private IBPlusTree<ColumnRowReference, int, AggregateKeyStorageContainer, PrimitiveListValueContainer<int>>? _temporaryTree;
        private IBPlusTreeBulkInserter<ColumnRowReference, int, AggregateKeyStorageContainer, PrimitiveListValueContainer<int>>? _temporaryTreeBulkInserter;
        private IBplusTreeBulkSearch<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer, AggregateSearchComparer>? _treeBulkSearch;
        private IObjectState<bool>? m_hasSentInitialData;
        private readonly Dictionary<SharedTreeKey, SharedGroupValueTree> _sharedTrees = new();

        private ColumnStore.Column[] outputColumns;
        // Column indices left out of the emit set. Those columns never reach an emitted batch, so
        // the emit has to release them. Fixed for the operator, so it is resolved once.
        private readonly int[] _nonEmittedColumnIndices;
        private PrimitiveList<int>? weights;
        private PrimitiveList<uint>? iterations;
        // Retraction rows are emitted as their own batch. Within one watermark a temp leaf can span
        // multiple persisted leaves; the stateless measure forward values are produced per persisted
        // leaf while the group/weights/shared-tree columns are produced once up front. Mixing the
        // retraction rows into the same columns would interleave the two orderings and misalign the
        // columns, so the retractions go into a parallel column set and are emitted separately.
        private ColumnStore.Column[] _retractColumns = Array.Empty<ColumnStore.Column>();
        private PrimitiveList<int>? _retractWeights;
        private PrimitiveList<uint>? _retractIterations;
        private uint m_currentIteration;

        internal const string DisableStagedTreeSwitchName = "FlowtideDotNet.DisableBulkAggregateStagedTree";

        internal static readonly StagedTreeDefaults StagedDefaults = new StagedTreeDefaults(DisableStagedTreeSwitchName);

        /// <summary>
        /// Enables Tier-3 double-buffered ephemeral B+ tree staging for scattered group keys.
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

        private readonly StagedTreeCoordinator _stagedCoordinator;
        private readonly bool _canUseStagedTree;
        private bool _currentBatchPreSorted;
        private bool _currentBatchDeferLastGroupDelete;
        private bool _primaryTrackWasBuffering;
        private bool _primaryTrackHitByteCeiling;
        private long _primaryTrackMissesBefore;
        private long[] _sharedTreeMissesBefore = Array.Empty<long>();
        private readonly DataValueContainer _preSortPrevContainer = new DataValueContainer();
        private readonly DataValueContainer _preSortCurrContainer = new DataValueContainer();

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

        internal StagedTreeDefaults CoordinatorDefaultsForTests => _stagedCoordinator.Defaults;

        internal bool IsStagedSupportedForTests => _canUseStagedTree;

        internal long StagedSwapsCount => _stagedCoordinator.StagedSwapsCount;

        internal long L1LockContentionsForTests => _stagedCoordinator.L1LockContentionsForTests;

        internal long StagedChannelWaitReusesForTests => _stagedCoordinator.StagedChannelWaitReusesForTests;

        internal long FinishStagedDrainEntriesForTests => _stagedCoordinator.FinishStagedDrainEntriesForTests;

        internal long ChannelWritesBlockedForTests => _stagedCoordinator.ChannelWritesBlockedForTests;

        internal bool L1LockAvailableForTests => _stagedCoordinator.L1LockAvailableForTests;

        internal bool IsAbortedForTests => _stagedCoordinator.IsAbortedForTests;

        internal Task? DrainTaskForTests => _stagedCoordinator.GetDrainTaskForTests();

        internal bool HasDeferredRows => _stagedCoordinator.HasDeferredRows;

        internal bool IsStagedActiveForTests => _stagedCoordinator.IsStagedActive(0);

        internal bool ShouldEscalateForTests => _stagedCoordinator.ShouldEscalate(0);

        internal bool IsStagedDrainingForTests => _stagedCoordinator.IsStagedDraining(0);

        internal bool IsBufferingForTests => _stagedCoordinator.IsBuffering(0);

        internal long PrimaryCacheMissesForTests => _tree?.CacheMisses ?? 0;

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

        public BulkAggregateOperator(AggregateRelation aggregateRelation, FunctionsRegister functionsRegister, ExecutionDataflowBlockOptions executionDataflowBlockOptions) : base(executionDataflowBlockOptions)
        {
            this._aggregateRelation = aggregateRelation;
            // Known from the plan, nothing is looked at per batch
            _groupsHoldReferences = aggregateRelation.Hint.Optimizations.Properties.TryGetValue(FlowtideDotNet.Core.Engine.LateMaterialization.LateMaterializationHints.GroupsOnReference, out var onReference) && onReference == "true";
            this._functionsRegister = functionsRegister;
            _measures = new IColumnBulkAggregation[aggregateRelation.Measures?.Count ?? 0];
            _measureFilters = new Func<EventBatchData, int, bool>?[aggregateRelation.Measures?.Count ?? 0];
            _measureLookups = new int[aggregateRelation.Measures?.Count ?? 0][];
            _rowReferenceBuffer = Array.Empty<ColumnRowReference>();
            _rowValuesBuffer = Array.Empty<ColumnAggregateStateReference>();

            int groupLength = 0;
            if (aggregateRelation.Groupings != null && aggregateRelation.Groupings.Count > 0)
            {
                if (aggregateRelation.Groupings.Count > 1)
                {
                    throw new InvalidOperationException("Aggregate operator only supports one grouping set at this point");
                }

                var grouping = aggregateRelation.Groupings[0];
                groupLength = grouping.GroupingExpressions.Count;
            }

            m_groupLength = groupLength;
            outputColumns = new ColumnStore.Column[groupLength + _measures.Length];
            _nonEmittedColumnIndices = BuildNonEmittedColumnIndices(aggregateRelation, outputColumns.Length);

            _batchSorter = new BatchSorter(groupLength);

            int inputColumnCount = aggregateRelation.Input.OutputLength;
            var stagedKeyOrder = BuildStagedKeyOrder(aggregateRelation, inputColumnCount, out _canUseStagedTree);
            _stagedCoordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(stagedKeyOrder, inputColumnCount, "agg_stg", alignChunksToKeyOrder: true)
                },
                StagedDefaults,
                executionDataflowBlockOptions.TaskScheduler,
                (_, msg, time) => ProcessBatch(msg, time),
                ProcessPreSortedChunkToChannel,
                AbandonLookups,
                stagedSupported: _canUseStagedTree,
                separateTier2Iterations: true);

            if (aggregateRelation.Measures != null)
            {
                for (int i = 0; i < aggregateRelation.Measures.Count; i++)
                {
                    if (_functionsRegister.TryGetBulkAggregationFunction(aggregateRelation.Measures[i].Measure.ExtensionUrn, aggregateRelation.Measures[i].Measure.ExtensionName, out var func))
                    {
                        var measure = func.Create(aggregateRelation.Measures[i].Measure, functionsRegister);
                        _measures[i] = measure;
                        var filter = aggregateRelation.Measures[i].Filter;
                        if (filter != null)
                        {
                            _measureFilters[i] = ColumnBooleanCompiler.Compile(filter, _functionsRegister);
                        }
                    }
                    else
                    {
                        throw new NotSupportedException($"Bulk aggregate operator only works with bulk ready aggregations. Not found: {aggregateRelation.Measures[i].Measure.ExtensionUrn}:{aggregateRelation.Measures[i].Measure.ExtensionName}");
                    }
                }
            }
        }

        public override string DisplayName => "Aggregation";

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
            Debug.Assert(_tree != null);
            Debug.Assert(m_groupValues != null);
            Debug.Assert(m_temporaryStateValues != null);
            Debug.Assert(m_hasSentInitialData != null);

            _stagedCoordinator.EnsureFlushedForCheckpoint("Deferred aggregate data pending at checkpoint, OnCheckpointFlush should have flushed it.");

            await _tree.Commit();

            if (_temporaryTree != null)
            {
                await _temporaryTree.Commit();
            }

            foreach (var sharedTree in _sharedTrees.Values)
            {
                await sharedTree.Tree.Commit();
            }

            for (int i = 0; i < _measures.Length; i++)
            {
                await _measures[i].CommitAsync();
            }

            for (int i = 0; i < m_groupValues.Length; i++)
            {
                if (m_groupDirectFields![i] == -1)
                {
                    m_groupValues[i].Dispose();
                    m_groupValues[i] = ColumnFactory.Get(MemoryAllocator);
                }
                else
                {
                    m_groupValues[i] = null!;
                }
            }
            for (int i = 0; i < m_temporaryStateValues.Length; i++)
            {
                m_temporaryStateValues[i].Dispose();
                m_temporaryStateValues[i] = ColumnFactory.Get(MemoryAllocator);
            }

            await m_hasSentInitialData.Commit();
        }

        // Checkpoints arrive independently of watermarks, keep buffering latched
        protected override IAsyncEnumerable<StreamEventBatch> OnCheckpointFlush()
        {
            var flushed = _stagedCoordinator.FlushAll();
            // Nothing more to do, and nothing allocated, without references
            return _groupsHoldReferences ? FlushAndEmit(flushed) : flushed;
        }

        // No watermark came: groups on references go out here
        private async IAsyncEnumerable<StreamEventBatch> FlushAndEmit(IAsyncEnumerable<StreamEventBatch> flushed)
        {
            await foreach (var batch in flushed)
            {
                yield return batch;
            }
            // Not the watermark path: buffering stays as it is
            await foreach (var batch in EmitChanges())
            {
                yield return batch;
            }
        }

        // Buffered data must be visible to the loop before it can settle
        protected override IAsyncEnumerable<StreamEventBatch> OnLockingEventPrepare()
        {
            return _stagedCoordinator.FlushAll();
        }

        protected override async IAsyncEnumerable<StreamEventBatch> OnWatermark(Watermark watermark)
        {
            // Buffered and staged batches must be in state before emitting results
            CancellationToken.ThrowIfCancellationRequested();
            await foreach (var batch in _stagedCoordinator.OnWatermark())
            {
                yield return batch;
                CancellationToken.ThrowIfCancellationRequested();
            }
            await foreach (var batch in EmitChanges())
            {
                yield return batch;
            }
        }

        // Sends the groups that changed since the last emit
        private async IAsyncEnumerable<StreamEventBatch> EmitChanges()
        {
            Debug.Assert(_temporaryTree != null);
            Debug.Assert(_treeBulkSearch != null);
            Debug.Assert(m_groupValues != null);
            Debug.Assert(m_hasSentInitialData != null);
            Debug.Assert(weights != null);
            Debug.Assert(iterations != null);

            int groupLength = m_groupValues.Length;

            if (!m_hasSentInitialData.Value)
            {
                if (groupLength == 0)
                {
                    bool isEmpty = true;
                    using (var testIterator = _tree!.CreateIterator())
                    {
                        await testIterator.SeekFirst();
                        await foreach (var page in testIterator)
                        {
                            if (page.CurrentPage.keys.Count > 0)
                            {
                                isEmpty = false;
                                break;
                            }
                        }
                    }

                    if (isEmpty)
                    {
                        for (int i = 0; i < m_temporaryStateValues!.Length; i++)
                        {
                            m_temporaryStateValues[i].Clear();
                            m_temporaryStateValues[i].Add(NullValue.Instance);
                        }
                        var emptyKey = new ColumnRowReference()
                        {
                            referenceBatch = new EventBatchData(m_groupValues),
                            RowIndex = 0
                        };
                        var defaultState = new ColumnAggregateStateReference()
                        {
                            referenceBatch = m_temporaryStateBatch!,
                            RowIndex = 0,
                            valueSent = false,
                            weight = 0
                        };
                        await _tree.Upsert(emptyKey, defaultState);
                    }
                }

                int totalProcessed = 0;
                using var iterator = _tree!.CreateIterator();
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    CancellationToken.ThrowIfCancellationRequested();
                    var currentLeaf = page.CurrentPage;
                    totalProcessed += currentLeaf.keys.Count;

                    if (currentLeaf.keys.Count == 0)
                    {
                        continue;
                    }

                    if (_watermarkColumnReferences.Length < currentLeaf.keys.Count)
                    {
                        _watermarkColumnReferences = new ColumnReference[currentLeaf.keys.Count];
                    }

                    for (int m = 0; m < _measures.Length; m++)
                    {
                        var measureColIndex = groupLength + m;
                        await _measures[m].FetchValuesAsync(currentLeaf.keys._data.GetColumns_Unsafe(), currentLeaf.keys.Count, outputColumns[measureColIndex]);

                        var stateCol = currentLeaf.values._eventBatch.GetColumn(m);
                        for (int c = 0; c < currentLeaf.keys.Count; c++)
                        {
                            _watermarkColumnReferences[c] = new ColumnReference(stateCol, c, currentLeaf);
                        }

                        await _measures[m].GetValuesAsync(currentLeaf.keys._data.GetColumns_Unsafe(), _watermarkColumnReferences, 0, currentLeaf.keys.Count, outputColumns[measureColIndex]);
                    }

                    var sourceColumns = currentLeaf.keys._data.GetColumns_Unsafe();
                    for (int c = 0; c < groupLength; c++)
                    {
                        outputColumns[c].InsertRangeFrom(outputColumns[c].Count, sourceColumns[c], 0, currentLeaf.keys.Count);
                    }

                    weights!.InsertStaticRange(weights.Count, 1, currentLeaf.keys.Count);
                    iterations!.InsertStaticRange(iterations.Count, m_currentIteration, currentLeaf.keys.Count);

                    currentLeaf.EnterWriteLock();
                    var previousValueSent = currentLeaf.values._previousValueSent;
                    for (int i = 0; i < currentLeaf.keys.Count; i++)
                    {
                        previousValueSent[i] = true;
                    }

                    Debug.Assert(_watermarkValueContainer != null);
                    for (int m = 0; m < _measures.Length; m++)
                    {
                        var previousValueCol = currentLeaf.values._eventBatch.GetColumn(_measures.Length + m);
                        var measureColIndex = groupLength + m;
                        var pageStart = outputColumns[measureColIndex].Count - currentLeaf.keys.Count;
                        for (int c = 0; c < currentLeaf.keys.Count; c++)
                        {
                            outputColumns[measureColIndex].GetValueAt(pageStart + c, _watermarkValueContainer, default);
                            previousValueCol.UpdateAt(c, _watermarkValueContainer);
                        }
                    }
                    currentLeaf.ExitWriteLock();

                    {
                        var bTree = (BPlusTree<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer>)_tree!;
                        var isFull = bTree.m_stateClient.AddOrUpdate(currentLeaf.Id, currentLeaf);
                        if (isFull)
                        {
                            await bTree.m_stateClient.WaitForNotFullAsync();
                        }
                    }

                    if (weights.Count >= 100)
                    {
                        yield return TakeForwardBatch();
                    }
                }

                if (weights.Count > 0)
                {
                    yield return TakeForwardBatch();
                }

                m_hasSentInitialData.Value = true;
            }
            else
            {
                int totalProcessed = 0;
                using var iterator = _temporaryTree.CreateIterator();
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    CancellationToken.ThrowIfCancellationRequested();
                    var currentLeaf = page.CurrentPage;
                    totalProcessed += currentLeaf.keys.Count;

                    if (currentLeaf.keys.Count == 0)
                    {
                        continue;
                    }

                    if (_watermarkRowReferences.Length < currentLeaf.keys.Count)
                    {
                        _watermarkRowReferences = new ColumnRowReference[currentLeaf.keys.Count];
                        _watermarkColumnReferences = new ColumnReference[currentLeaf.keys.Count];
                        _watermarkIndices = new int[currentLeaf.keys.Count];
                        // indices will always just be incremented since data is always sorted from the tree
                        for (int i = 0; i < _watermarkIndices.Length; i++)
                        {
                            _watermarkIndices[i] = i;
                        }
                    }

                    for (int i = 0; i < currentLeaf.keys.Count; i++)
                    {
                        // Map row references, this is simply for the bulk search interface
                        _watermarkRowReferences[i] = new ColumnRowReference()
                        {
                            referenceBatch = currentLeaf.keys._data,
                            RowIndex = i
                        };
                    }

                    Debug.Assert(_pageStartBuffer != null);
                    var pageStart = _pageStartBuffer;
                    for (int m = 0; m < _measures.Length; m++)
                    {
                        var measureColIndex = groupLength + m;
                        pageStart[m] = outputColumns[measureColIndex].Count;
                        await _measures[m].FetchValuesAsync(page.Keys._data.GetColumns_Unsafe(), page.Keys.Count, outputColumns[measureColIndex]);
                    }

                    var sourceColumns = currentLeaf.keys._data.GetColumns_Unsafe();
                    for (int c = 0; c < groupLength; c++)
                    {
                        outputColumns[c].InsertRangeFrom(outputColumns[c].Count, sourceColumns[c], 0, currentLeaf.keys.Count);
                    }

                    weights!.InsertStaticRange(weights.Count, 1, currentLeaf.keys.Count);
                    iterations!.InsertStaticRange(iterations.Count, m_currentIteration, currentLeaf.keys.Count);

                    // Current leaf have data sorted already, so no need to sort, take data and search in persisted tree to get states
                    await _treeBulkSearch.Start(_watermarkRowReferences, currentLeaf.keys.Count, _watermarkIndices);

                    while (await _treeBulkSearch.MoveNextLeaf())
                    {
                        CancellationToken.ThrowIfCancellationRequested();
                        var persistedLeaf = _treeBulkSearch.CurrentLeaf;
                        var currentResults = _treeBulkSearch.CurrentResults;
                        var previousValueSent = persistedLeaf.values._previousValueSent;

                        if (currentResults.Count == 0)
                        {
                            continue;
                        }

                        var firstIndex = currentResults[0].KeyIndex;
                        var lastIndex = currentResults[currentResults.Count - 1].KeyIndex;

                        for (int m = 0; m < _measures.Length; m++)
                        {
                            var measureColIndex = groupLength + m;
                            for (int c = 0; c < currentResults.Count; c++)
                            {
                                var stateCol = persistedLeaf.values._eventBatch.GetColumn(m);
                                _watermarkColumnReferences[firstIndex + c] = new ColumnReference(stateCol, currentResults[c].LowerBound, persistedLeaf);
                            }

                            await _measures[m].GetValuesAsync(page.Keys._data.GetColumns_Unsafe(), _watermarkColumnReferences, firstIndex, lastIndex - firstIndex + 1, outputColumns[measureColIndex]);
                        }

                        // Add output for previously sent data for retraction
                        persistedLeaf.EnterWriteLock();
                        for (int i = 0; i < currentResults.Count; i++)
                        {
                            var lower = currentResults[i].LowerBound;
                            if (lower < 0)
                            {
                                if (currentResults[i].ContinuesToNextLeaf)
                                {
                                    continue;
                                }
                                else
                                {
                                    throw new InvalidOperationException("Lower bound should not be negative for a leaf that does not continue to the next leaf.");
                                }
                            }
                            var valueSent = previousValueSent[lower];
                            if (valueSent)
                            {
                                // Previous value has been sent, so we need to send a retraction. Retractions
                                // go into their own column set (see _retractColumns) so they are not
                                // interleaved with the per-leaf forward values, which would misalign the
                                // columns when a temp leaf spans multiple persisted leaves.
                                _retractWeights!.Add(-1);
                                _retractIterations!.Add(m_currentIteration);
                                for (int c = 0; c < groupLength; c++)
                                {
                                    _retractColumns[c].InsertRangeFrom(_retractColumns[c].Count, currentLeaf.keys._data.Columns[c], currentResults[i].KeyIndex, 1);
                                }
                                for (int m = 0; m < _measures.Length; m++)
                                {
                                    var previousValueCol = persistedLeaf.values._eventBatch.GetColumn(_measures.Length + m);
                                    _retractColumns[groupLength + m].InsertRangeFrom(_retractColumns[groupLength + m].Count, previousValueCol, lower, 1);
                                }
                            }
                            previousValueSent[lower] = true;
                        }

                        // Update previous sent value column for all data
                        Debug.Assert(_watermarkValueContainer != null);
                        for (int m = 0; m < _measures.Length; m++)
                        {
                            var previousValueCol = persistedLeaf.values._eventBatch.GetColumn(_measures.Length + m);
                            var measureColIndex = groupLength + m;
                            for (int c = 0; c < currentResults.Count; c++)
                            {
                                if (currentResults[c].LowerBound < 0)
                                {
                                    // Skip not-found results (see the retraction loop above).
                                    continue;
                                }
                                outputColumns[measureColIndex].GetValueAt(pageStart[m] + currentResults[c].KeyIndex, _watermarkValueContainer, default);
                                previousValueCol.UpdateAt(currentResults[c].LowerBound, _watermarkValueContainer);
                            }
                        }

                        persistedLeaf.ExitWriteLock();

                        {
                            var bTree = (BPlusTree<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer>)_tree!;
                            var isFull = bTree.m_stateClient.AddOrUpdate(persistedLeaf.Id, persistedLeaf);
                            if (isFull)
                            {
                                await bTree.m_stateClient.WaitForNotFullAsync();
                            }
                        }
                    }

                    if (weights.Count + _retractWeights!.Count >= 100)
                    {
                        if (weights.Count > 0)
                        {
                            yield return TakeForwardBatch();
                        }
                        if (_retractWeights.Count > 0)
                        {
                            yield return TakeRetractBatch();
                        }
                    }
                }

                if (weights.Count > 0)
                {
                    yield return TakeForwardBatch();
                }
                if (_retractWeights!.Count > 0)
                {
                    yield return TakeRetractBatch();
                }
            }

            await _temporaryTree.Clear();
        }

        /// <summary>
        /// Resolves which column indices the emit set leaves out. Both column arrays are the same
        /// length for the operator's lifetime, so this is answered once instead of per emit.
        /// </summary>
        private static int[] BuildNonEmittedColumnIndices(AggregateRelation relation, int totalColumns)
        {
            if (!relation.EmitSet)
            {
                return Array.Empty<int>();
            }

            var emit = relation.Emit!;
            var emitted = new bool[totalColumns];
            for (int i = 0; i < emit.Count; i++)
            {
                var index = emit[i];
                // An out of range index is left to fail where it always did, on the emit itself.
                if (index >= 0 && index < totalColumns)
                {
                    emitted[index] = true;
                }
            }

            var count = 0;
            for (int i = 0; i < totalColumns; i++)
            {
                if (!emitted[i])
                {
                    count++;
                }
            }
            if (count == 0)
            {
                return Array.Empty<int>();
            }

            var result = new int[count];
            var next = 0;
            for (int i = 0; i < totalColumns; i++)
            {
                if (!emitted[i])
                {
                    result[next++] = i;
                }
            }
            return result;
        }

        private EventBatchData GetEmitBatchData() => GetEmitBatchData(outputColumns);

        private EventBatchData GetEmitBatchData(ColumnStore.Column[] columns)
        {
            if (_aggregateRelation.EmitSet)
            {
                var emit = _aggregateRelation.Emit!;
                var emitColumns = new ColumnStore.Column[emit.Count];
                for (int i = 0; i < emit.Count; i++)
                {
                    emitColumns[i] = columns[emit[i]];
                }

                // Every caller replaces the column array right after this. Only the emitted
                // columns go into the batch and are freed with it, the rest have no owner left.
                // Usually empty, in which case this costs nothing.
                var nonEmitted = _nonEmittedColumnIndices;
                for (int i = 0; i < nonEmitted.Length; i++)
                {
                    columns[nonEmitted[i]].Dispose();
                }

                return new EventBatchData(emitColumns);
            }
            return new EventBatchData(columns);
        }

        public void InitOutputColumns()
        {
            // Only re-allocate the set whose buffers were just handed off to an emitted batch.
            InitForwardColumns();
            InitRetractColumns();
        }

        private void InitForwardColumns()
        {
            var totalColumns = m_groupLength + _measures.Length;
            outputColumns = new ColumnStore.Column[totalColumns];
            for (int i = 0; i < totalColumns; i++)
            {
                outputColumns[i] = new ColumnStore.Column(MemoryAllocator);
            }
            weights = new PrimitiveList<int>(MemoryAllocator);
            iterations = new PrimitiveList<uint>(MemoryAllocator);
        }

        private void InitRetractColumns()
        {
            var totalColumns = m_groupLength + _measures.Length;
            _retractColumns = new ColumnStore.Column[totalColumns];
            for (int i = 0; i < totalColumns; i++)
            {
                _retractColumns[i] = new ColumnStore.Column(MemoryAllocator);
            }
            _retractWeights = new PrimitiveList<int>(MemoryAllocator);
            _retractIterations = new PrimitiveList<uint>(MemoryAllocator);
        }

        private StreamEventBatch TakeForwardBatch()
        {
            var emitData = GetEmitBatchData(outputColumns);
            var emitWeights = weights!;
            var emitIterations = iterations!;
            weights = null;
            iterations = null;
            outputColumns = Array.Empty<ColumnStore.Column>();
            var emitBatch = new StreamEventBatch(new EventBatchWeighted(emitWeights, emitIterations, emitData));
            try
            {
                InitForwardColumns();
            }
            catch
            {
                emitBatch.Return();
                throw;
            }
            return emitBatch;
        }

        private StreamEventBatch TakeRetractBatch()
        {
            var emitData = GetEmitBatchData(_retractColumns);
            var emitWeights = _retractWeights!;
            var emitIterations = _retractIterations!;
            _retractWeights = null;
            _retractIterations = null;
            _retractColumns = Array.Empty<ColumnStore.Column>();
            var emitBatch = new StreamEventBatch(new EventBatchWeighted(emitWeights, emitIterations, emitData));
            try
            {
                InitRetractColumns();
            }
            catch
            {
                emitBatch.Return();
                throw;
            }
            return emitBatch;
        }

        private static List<int> BuildStagedKeyOrder(AggregateRelation aggregateRelation, int inputColumnCount, out bool canUseStagedTree)
        {
            var keyOrder = new List<int>();
            if (inputColumnCount <= 0 || aggregateRelation.Groupings == null || aggregateRelation.Groupings.Count != 1)
            {
                canUseStagedTree = false;
                return keyOrder;
            }

            var expressions = aggregateRelation.Groupings[0].GroupingExpressions;
            if (expressions.Count == 0)
            {
                canUseStagedTree = false;
                return keyOrder;
            }

            for (int i = 0; i < expressions.Count; i++)
            {
                if (expressions[i] is DirectFieldReference directField &&
                    directField.ReferenceSegment is StructReferenceSegment structSeg &&
                    structSeg.Child == null &&
                    structSeg.Field >= 0 &&
                    structSeg.Field < inputColumnCount)
                {
                    if (!keyOrder.Contains(structSeg.Field))
                    {
                        keyOrder.Add(structSeg.Field);
                    }
                }
                else
                {
                    keyOrder.Clear();
                    canUseStagedTree = false;
                    return keyOrder;
                }
            }

            canUseStagedTree = keyOrder.Count > 0;
            return keyOrder;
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
            _currentBatchDeferLastGroupDelete = writer.LastGroupContinues;
            var savedInserter = _treeBulkInserter;
            _treeBulkInserter = _stagedTreeBulkInserter ??=
                ((IBPlusTreePrefetchBulkInserter<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer>)savedInserter!).CreateLeafPrefetchWrapper();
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
                _treeBulkInserter = savedInserter;
                _currentBatchPreSorted = false;
                _currentBatchDeferLastGroupDelete = false;
            }
        }

        private void BeginPrimaryBatch()
        {
            if (!_currentBatchPreSorted && _stagedCoordinator.IsStagedEnabled)
            {
                _primaryTrackWasBuffering = _stagedCoordinator.IsBuffering(0);
                _primaryTrackHitByteCeiling = _stagedCoordinator.TakeNextFlushHitByteCeiling(0);
                if (_primaryTrackWasBuffering)
                {
                    _primaryTrackMissesBefore = _tree!.CacheMisses;
                    if (_sharedTrees.Count > 0)
                    {
                        int idx = 0;
                        foreach (var sharedTree in _sharedTrees.Values)
                        {
                            _sharedTreeMissesBefore[idx++] = sharedTree.Tree.CacheMisses;
                        }
                    }
                }
                else
                {
                    _primaryTrackMissesBefore = 0;
                }
            }
            else
            {
                _primaryTrackWasBuffering = false;
                _primaryTrackHitByteCeiling = false;
                _primaryTrackMissesBefore = 0;
            }
        }

        private void EndPrimaryBatch(int uniqueCounter, int leafHits)
        {
            if (_currentBatchPreSorted)
            {
                return;
            }

            if (!_stagedCoordinator.IsStagedEnabled)
            {
                // Preserve exact pre-change Tier-2 primary-tree signal when Tier-3 staging is disabled or unsupported
                _stagedCoordinator.RecordPrimaryBatch(0, uniqueCounter, leafHits, 0, false, false);
                return;
            }

            int deferRows = uniqueCounter;
            int deferLeafHits = leafHits;
            long treeMisses = _primaryTrackWasBuffering ? _tree!.CacheMisses - _primaryTrackMissesBefore : 0;

            int primaryRows = uniqueCounter;
            int primaryLeafHits = leafHits;
            long primaryMisses = treeMisses;
            bool primaryHeavyMiss = _primaryTrackWasBuffering
                && uniqueCounter >= DeferredInsertBuffer.MinRowsForSignal
                && leafHits > 0
                && treeMisses >= 1000
                && treeMisses * 2 >= leafHits;

            if (_sharedTrees.Count > 0)
            {
                bool trackMisses = _primaryTrackWasBuffering;
                bool trackEscalation = _primaryTrackWasBuffering || _primaryTrackHitByteCeiling;
                int idx = 0;
                foreach (var sharedTree in _sharedTrees.Values)
                {
                    int stRows = sharedTree.LastAppliedRowCount;
                    int stHits = stRows > 0 ? sharedTree.BulkInserter.LeafHitCount : 0;
                    long stMisses = trackMisses ? sharedTree.Tree.CacheMisses - _sharedTreeMissesBefore[idx] : 0;
                    idx++;

                    if (stRows >= DeferredInsertBuffer.MinRowsForSignal && stHits > 0)
                    {
                        bool moreScattered = deferRows < DeferredInsertBuffer.MinRowsForSignal
                            || deferLeafHits <= 0
                            || (long)stRows * deferLeafHits < (long)deferRows * stHits;
                        if (moreScattered)
                        {
                            deferRows = stRows;
                            deferLeafHits = stHits;
                            if (trackEscalation && !primaryHeavyMiss)
                            {
                                primaryRows = stRows;
                                primaryLeafHits = stHits;
                                primaryMisses = stMisses;
                            }
                        }

                        if (trackMisses && stMisses >= 1000 && stMisses * 2 >= stHits && (!primaryHeavyMiss || stMisses > primaryMisses))
                        {
                            primaryHeavyMiss = true;
                            primaryRows = stRows;
                            primaryLeafHits = stHits;
                            primaryMisses = stMisses;
                        }
                    }
                }
            }

            _stagedCoordinator.RecordPrimaryBatch(0, deferRows, deferLeafHits, primaryRows, primaryLeafHits, primaryMisses, _primaryTrackWasBuffering, _primaryTrackHitByteCeiling);
        }

        private void AbandonLookups()
        {
            _currentBatchPreSorted = false;
            _currentBatchDeferLastGroupDelete = false;
            BatchDone();
            _treeBulkSearch?.Dispose();
            if (_rowReferenceBuffer.Length > 0)
            {
                Array.Clear(_rowReferenceBuffer);
            }
            if (_rowValuesBuffer.Length > 0)
            {
                Array.Clear(_rowValuesBuffer);
            }
            if (_watermarkRowReferences.Length > 0)
            {
                Array.Clear(_watermarkRowReferences);
            }
            if (_watermarkColumnReferences.Length > 0)
            {
                Array.Clear(_watermarkColumnReferences);
            }
            for (int i = 0; i < outputColumns.Length; i++)
            {
                outputColumns[i]?.Clear();
            }
            weights?.Clear();
            iterations?.Clear();
            for (int i = 0; i < _retractColumns.Length; i++)
            {
                _retractColumns[i]?.Clear();
            }
            _retractWeights?.Clear();
            _retractIterations?.Clear();
        }

        private async IAsyncEnumerable<StreamEventBatch> ProcessBatch(StreamEventBatch msg, long time)
        {
            try
            {
                await foreach (var batch in ProcessBatchCore(msg, time))
                {
                    yield return batch;
                }
            }
            finally
            {
                BatchDone();
            }
        }

        /// <summary>
        /// Releases the per batch projections that the measures and shared trees allocate in NewBatch.
        /// Without this the last batch keeps its columns until the operator is disposed, and since the
        /// column finalizer does not free anything that memory is gone for good.
        /// Runs in a finally so it also happens if the consumer stops enumerating early.
        /// </summary>
        private void BatchDone()
        {
            for (int i = 0; i < _measures.Length; i++)
            {
                _measures[i].BatchDone();
            }
            foreach (var sharedTree in _sharedTrees.Values)
            {
                sharedTree.BatchDone();
            }
            if (m_groupValues != null && m_groupDirectFields != null)
            {
                for (int i = 0; i < m_groupValues.Length; i++)
                {
                    if (m_groupDirectFields[i] != -1)
                    {
                        m_groupValues[i] = null!;
                    }
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> ProcessBatchCore(StreamEventBatch msg, long time)
        {
            if (msg.Data.Count > 0)
            {
                // Take first iteration
                m_currentIteration = msg.Data.Iterations[0];
            }
            Debug.Assert(m_groupValues != null);
            Debug.Assert(m_temporaryStateValues != null);
            Debug.Assert(m_temporaryStateBatch != null);
            Debug.Assert(_temporaryTreeBulkInserter != null);

            // Call each measure to initialize the new batch
            for (int i = 0; i< _measures.Length; i++)
            {
                _measures[i].NewBatch(msg.Data.Weights, msg.Data.EventBatchData);
            }

            foreach (var sharedTree in _sharedTrees.Values)
            {
                sharedTree.NewBatch(msg.Data.Weights, msg.Data.EventBatchData, MemoryAllocator);
            }

            var data = msg.Data;
            var dataCount = data.Count;

            // Pre compute group by columns, so we can do sorting and have better cache locality for the measures computation
            for (int i = 0; i < m_groupValues.Length; i++)
            {
                var directFieldIndex = m_groupDirectFields![i];
                if (directFieldIndex != -1)
                {
                    m_groupValues[i] = data.EventBatchData.Columns[directFieldIndex];
                }
                else
                {
                    ((ColumnStore.Column)m_groupValues[i]).Clear();
                }
            }
            for (int i = 0; i < m_temporaryStateValues.Length; i++)
            {
                m_temporaryStateValues[i].Clear();
                // add null for all temporary state values, so if its a new value it can update the state during compute
                m_temporaryStateValues[i].InsertNullRange(0, msg.Data.Count);
            }

            if (groupExpressions != null)
            {
                // Take column by column to try and reuse cache
                for (int k = 0; k < groupExpressions.Count; k++)
                {
                    var exprInfo = groupExpressions[k];
                    // A computed slot owns its column, a borrowed one would corrupt the group key
                    if (m_groupDirectFields![exprInfo.GroupIndex] != -1)
                    {
                        throw new InvalidOperationException($"Group slot {exprInfo.GroupIndex} is computed but bound to input field {m_groupDirectFields[exprInfo.GroupIndex]}, the group state was not rebuilt.");
                    }
                    var targetColumn = (ColumnStore.Column)m_groupValues[exprInfo.GroupIndex];
                    for (int i = 0; i < dataCount; i++)
                    {
                        exprInfo.Expression(data.EventBatchData, i, targetColumn);
                    }
                }
            }

            var groupValuesBatch = new EventBatchData(m_groupValues);

            // Start of sorting
            if (_groupedSortIndices.Length < dataCount)
            {
                _groupedSortIndices = new int[dataCount];
                _groupSortLookup = new int[dataCount];
                _duplicateTags = new int[dataCount];
                _noDuplicateIndices = new int[dataCount];
                _outputToTemp = new bool[dataCount];
                _isDeleted = new bool[dataCount];
                _filterIndicesBuffer = new int[dataCount];
            }

            for (int i = 0; i < dataCount; i++)
            {
                _groupedSortIndices[i] = i;
            }

            // Do sorting based on group columns (pre-sorted staged chunks only need adjacent duplicate tagging)
            // Create indirection lookup from original value to sorted value, so filters can run in sequential order but adding the sorted index
            if (_currentBatchPreSorted && m_groupValues.Length > 0)
            {
                TagPreSortedData(dataCount);
            }
            else
            {
                SortData(dataCount);
            }

            for (int i = 0; i < dataCount; i++)
            {
                _groupSortLookup[_groupedSortIndices[i]] = _duplicateTags[i];
            }

            for (int i = 0; i < _measures.Length; i++)
            {
                if (_measures[i] is ISharedTreeColumnAggregation sharedMeasure)
                {
                    sharedMeasure.SetGroupMapping(_groupSortLookup);
                }
            }

            // Create lookup arrays for measures with filters, so we can iterate only on the relevant rows for each measure in the aggregation phase
            for (int i = 0; i < _measures.Length; i++)
            {
                var measureFilter = _measureFilters[i];
                if (measureFilter != null)
                {
                    if (_measureLookups[i] == null || _measureLookups[i].Length < dataCount)
                    {
                        // Create lookup array for each measure
                        _measureLookups[i] = new int[dataCount];
                    }
                    var lookupArray = _measureLookups[i];
                    int rowCounter = 0;
                    for (int j = 0; j < dataCount; j++)
                    {
                        var physicalIndex = _groupedSortIndices[j];
                        if (measureFilter(data.EventBatchData, physicalIndex))
                        {
                            lookupArray[rowCounter++] = physicalIndex;
                        }
                    }
                    await _measures[i].StoreAsync(data.Weights, m_groupValues, data.EventBatchData, lookupArray.AsSpan(0, rowCounter));
                }
                else
                {
                    await _measures[i].StoreAsync(data.Weights, m_groupValues, data.EventBatchData, _groupedSortIndices.AsSpan(0, dataCount));
                }
            }

            BeginPrimaryBatch();
            foreach (var sharedTree in _sharedTrees.Values)
            {
                await sharedTree.StoreAsync(data.Weights, m_groupValues, _groupedSortIndices.AsSpan(0, dataCount), data.EventBatchData);
            }

            if (_rowReferenceBuffer.Length < dataCount)
            {
                _rowReferenceBuffer = new ColumnRowReference[dataCount];
                _rowValuesBuffer = new ColumnAggregateStateReference[dataCount];
            }

            _computeRanges.Clear();

            int uniqueCounter = 0;
            if (dataCount > 0)
            {
                if (m_groupValues.Length == 0)
                {
                    long weightCounter = 0;
                    for (int i = 0; i < dataCount; i++)
                    {
                        weightCounter += data.Weights[i];
                    }

                    _rowReferenceBuffer[0] = new ColumnRowReference()
                    {
                        referenceBatch = groupValuesBatch,
                        RowIndex = 0
                    };
                    _rowValuesBuffer[0] = new ColumnAggregateStateReference()
                    {
                        referenceBatch = m_temporaryStateBatch,
                        RowIndex = 0,
                        valueSent = false,
                        weight = (int)weightCounter
                    };
                    _noDuplicateIndices[0] = 0;
                    _duplicateTags[0] = 0;
                    _computeRanges.Add(new AggregateComputeRange()
                    {
                        start = 0,
                        length = dataCount
                    });
                    uniqueCounter = 1;
                }
                else
                {
                    int lastTag = _duplicateTags[0];
                    int uniqueIndex = 0;
                    var weightCounter = data.Weights[_groupedSortIndices[uniqueIndex]];

                    for (int i = 1; i < dataCount; i++)
                    {
                        if (_duplicateTags[i] == lastTag)
                        {
                            var sortedIndex = _groupedSortIndices[i];
                            weightCounter += data.Weights[sortedIndex];
                        }
                        else
                        {
                            var sortedIndex = _groupedSortIndices[uniqueIndex];
                            _rowReferenceBuffer[sortedIndex] = new ColumnRowReference()
                            {
                                referenceBatch = groupValuesBatch,
                                RowIndex = sortedIndex
                            };
                            _rowValuesBuffer[sortedIndex] = new ColumnAggregateStateReference()
                            {
                                referenceBatch = m_temporaryStateBatch,
                                RowIndex = sortedIndex,
                                valueSent = false,
                                weight = weightCounter
                            };
                            _noDuplicateIndices[uniqueCounter] = sortedIndex;
                            _duplicateTags[uniqueCounter] = uniqueCounter;

                            _computeRanges.Add(new AggregateComputeRange()
                            {
                                start = uniqueIndex,
                                length = i - uniqueIndex
                            });
                            uniqueCounter++;

                            weightCounter = data.Weights[_groupedSortIndices[i]];
                            lastTag = _duplicateTags[i];
                            uniqueIndex = i;
                        }
                    }
                    var sortedIndexLast = _groupedSortIndices[uniqueIndex];
                    _rowReferenceBuffer[sortedIndexLast] = new ColumnRowReference()
                    {
                        referenceBatch = groupValuesBatch,
                        RowIndex = sortedIndexLast
                    };
                    _rowValuesBuffer[sortedIndexLast] = new ColumnAggregateStateReference()
                    {
                        referenceBatch = m_temporaryStateBatch,
                        RowIndex = sortedIndexLast,
                        valueSent = false,
                        weight = weightCounter
                    };
                    _noDuplicateIndices[uniqueCounter] = sortedIndexLast;
                    _duplicateTags[uniqueCounter] = uniqueCounter;
                    _computeRanges.Add(new AggregateComputeRange()
                    {
                        start = uniqueIndex,
                        length = dataCount - uniqueIndex
                    });

                    uniqueCounter++;
                }
            }

            int totalBatchSize = 0;
            for (int i = 0; i < m_groupValues.Length; i++)
            {
                totalBatchSize += m_groupValues[i].GetByteSize();
            }

            Debug.Assert(_treeBulkInserter != null);
            Debug.Assert(weights != null);

            for (int i = 0; i < uniqueCounter; i++)
            {
                _outputToTemp[i] = false;
                _isDeleted[i] = false;
            }
            
            var mutator = new BulkAggregateMutator(
                _measures,
                _measureFilters,
                _filterIndicesBuffer,
                data.Weights,
                data.EventBatchData,
                _groupedSortIndices,
                _computeRanges,
                outputColumns,
                weights,
                _outputToTemp,
                _isDeleted);

            // Apply the batch, mutator handles calling compute on measures for a group of values
            if (_currentBatchDeferLastGroupDelete)
            {
                var continuingMutator = new BulkAggregateContinuingMutator(mutator, uniqueCounter - 1);
                await _treeBulkInserter.ApplyBatch(_rowReferenceBuffer, _rowValuesBuffer, uniqueCounter, _noDuplicateIndices, _duplicateTags, continuingMutator, totalBatchSize);
            }
            else
            {
                await _treeBulkInserter.ApplyBatch(_rowReferenceBuffer, _rowValuesBuffer, uniqueCounter, _noDuplicateIndices, _duplicateTags, mutator, totalBatchSize);
            }

            // Unique group count, leaf hits, and cache misses drive Tier-2/Tier-3 buffering
            EndPrimaryBatch(uniqueCounter, _treeBulkInserter.LeafHitCount);

            // Temporary should be moved
            if (_tempIndices.Length < uniqueCounter)
            {
                _tempIndices = new int[uniqueCounter];
                _tempDuplicateTags = new int[uniqueCounter];
            }
            if (_tempValues.Length < dataCount)
            {
                _tempValues = new int[dataCount];
            }

            int count = 0;
            for (int i = 0; i < uniqueCounter; i++)
            {
                if (_isDeleted[i])
                {
                    var lookupIndex = _noDuplicateIndices[i];
                    _tempIndices[count] = lookupIndex;
                    _tempValues[lookupIndex] = -1;
                    _tempDuplicateTags[count] = count;
                    count++;
                }
                else if (_outputToTemp[i])
                {
                    var lookupIndex = _noDuplicateIndices[i];
                    _tempIndices[count] = lookupIndex;
                    _tempValues[lookupIndex] = 1;
                    _tempDuplicateTags[count] = count;
                    count++;
                }
            }

            // We now only insert 
            if (m_hasSentInitialData!.Value && count > 0)
            {
                var tempMutator = new BulkTemporaryMutator();
                // The keys and an int a row for its value
                await _temporaryTreeBulkInserter.ApplyBatch(_rowReferenceBuffer, _tempValues, count, _tempIndices, _tempDuplicateTags, tempMutator, totalBatchSize + count * sizeof(int));
            }
            
            // If there is any output here directly, we output it
            // This is deletes from persisted tree
            // Watermark only handles existing values
            if (weights.Count > 0)
            {
                Debug.Assert(iterations != null);
                iterations.InsertStaticRange(iterations.Count, m_currentIteration, weights.Count);
                yield return TakeForwardBatch();
            }
        }

        public override async ValueTask DisposeAsync()
        {
            try
            {
                await _stagedCoordinator.DisposeAsync();
            }
            finally
            {
                ReleaseOwnedColumns();
            }

            await base.DisposeAsync();
        }

        /// <summary>
        /// Releases every column set this operator owns. Called from both dispose and restore: a
        /// restore reuses this instance and replaces the fields, so anything released only on
        /// dispose would be orphaned there. Each field is cleared after release so a second call
        /// cannot free the same buffer twice.
        /// </summary>
        private void ReleaseOwnedColumns()
        {
            // Each shared tree holds the projected column of the last batch it saw, and a restore
            // clears the dictionary, so they have to be released here rather than dropped.
            foreach (var sharedTree in _sharedTrees.Values)
            {
                sharedTree.Dispose();
            }
            _sharedTrees.Clear();

            if (_retractIterations != null)
            {
                _retractIterations.Dispose();
                _retractIterations = null;
            }

            if (_retractWeights != null)
            {
                _retractWeights.Dispose();
                _retractWeights = null;
            }

            for (int i = 0; i < _retractColumns.Length; i++)
            {
                _retractColumns[i]?.Dispose();
            }
            _retractColumns = Array.Empty<ColumnStore.Column>();

            if (weights != null)
            {
                weights.Dispose();
                weights = null;
            }

            if (iterations != null)
            {
                iterations.Dispose();
                iterations = null;
            }

            for (int i = 0; i < outputColumns.Length; i++)
            {
                if (outputColumns[i] != null)
                {
                    outputColumns[i].Dispose();
                }
            }
            outputColumns = Array.Empty<ColumnStore.Column>();

            // A direct field slot in m_groupValues borrows the incoming batch's column instead of
            // owning one, disposing those would free data the source still owns.
            if (m_groupValues != null)
            {
                for (int i = 0; i < m_groupValues.Length; i++)
                {
                    if (m_groupDirectFields != null && m_groupDirectFields[i] != -1)
                    {
                        continue;
                    }
                    m_groupValues[i]?.Dispose();
                }
                m_groupValues = Array.Empty<IColumn>();
            }

            if (m_temporaryStateValues != null)
            {
                for (int i = 0; i < m_temporaryStateValues.Length; i++)
                {
                    m_temporaryStateValues[i]?.Dispose();
                }
                m_temporaryStateValues = Array.Empty<ColumnStore.Column>();
            }
        }

        protected override async Task InitializeOrRestore(IStateManagerClient stateManagerClient)
        {
            // Release previous-generation drainers and lookups before freeing owned columns
            await _stagedCoordinator.InitializeOrRestore(stateManagerClient, MemoryAllocator, Metrics, CancellationToken);

            // A restore reuses this instance and replaces every column field below. Released here
            // while m_groupDirectFields still describes the old set, that is what says which
            // m_groupValues slots are owned rather than borrowed.
            ReleaseOwnedColumns();

            m_currentIteration = 0;
            InitOutputColumns();

            m_hasSentInitialData = await stateManagerClient.GetOrCreateObjectStateAsync<bool>("initialDataSent");
            if (_aggregateRelation.Groupings != null && _aggregateRelation.Groupings.Count > 0)
            {
                if (_aggregateRelation.Groupings.Count > 1)
                {
                    throw new InvalidOperationException("Aggregate operator only supports one grouping set at this point");
                }

                var grouping = _aggregateRelation.Groupings[0];

                m_groupDirectFields = new int[grouping.GroupingExpressions.Count];
                m_groupValues = new IColumn[grouping.GroupingExpressions.Count];

                // Fresh arrays every restore, so always refill them
                {
                    groupExpressions = new List<GroupExpressionInfo>();
                    for (int i = 0; i < grouping.GroupingExpressions.Count; i++)
                    {
                        var expr = grouping.GroupingExpressions[i];
                        if (expr is DirectFieldReference directFieldReference &&
                            directFieldReference.ReferenceSegment is StructReferenceSegment structReferenceSegment &&
                            structReferenceSegment.Child == null)
                        {
                            m_groupDirectFields[i] = structReferenceSegment.Field;
                            m_groupValues[i] = null!;
                        }
                        else
                        {
                            m_groupDirectFields[i] = -1;
                            m_groupValues[i] = ColumnFactory.Get(MemoryAllocator);
                            groupExpressions.Add(new GroupExpressionInfo
                            {
                                GroupIndex = i,
                                Expression = ColumnProjectCompiler.Compile(expr, _functionsRegister)
                            });
                        }
                    }

                    if (groupExpressions.Count == 0)
                    {
                        groupExpressions = null;
                    }
                }
            }
            else
            {
                m_groupValues = Array.Empty<IColumn>();
                m_groupDirectFields = Array.Empty<int>();
            }

            m_temporaryStateValues = new ColumnStore.Column[(_aggregateRelation.Measures?.Count ?? 0) * 2];

            for (int i = 0; i < m_temporaryStateValues.Length; i++)
            {
                m_temporaryStateValues[i] = ColumnFactory.Get(MemoryAllocator);
            }
            m_temporaryStateBatch = new EventBatchData(m_temporaryStateValues);
            _pageStartBuffer = new int[_measures.Length];
            _watermarkValueContainer = new DataValueContainer();

            // Group and bind all ISharedTreeColumnAggregation measures by unique value expression and filter
            for (int i = 0; i < _measures.Length; i++)
            {
                if (_measures[i] is ISharedTreeColumnAggregation sharedMeasure && sharedMeasure.SupportsSharedTree)
                {
                    Expression? filter = default;
                    if (_aggregateRelation.Measures != null)
                    {
                        filter = _aggregateRelation.Measures[i].Filter;
                    }
                    var treeKey = new SharedTreeKey(sharedMeasure.ValueExpression, filter, sharedMeasure.IgnoreNulls);
                    if (!_sharedTrees.TryGetValue(treeKey, out var sharedTree))
                    {
                        var sharedTreeName = $"sharedtree_{i}";
                        
                        var bTree = await stateManagerClient.GetOrCreateTree(sharedTreeName,
                            new FlowtideDotNet.Storage.Tree.BPlusTreeOptions<BulkGroupValueRowReference, int, BulkGroupValueKeyContainer, PrimitiveListValueContainer<int>>()
                            {
                                Comparer = new BulkMinInsertComparer(m_groupValues.Length),
                                KeySerializer = new BulkGroupValueKeyStorageSerializer(m_groupValues.Length, MemoryAllocator),
                                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(MemoryAllocator),
                                UseByteBasedPageSizes = true,
                                MemoryAllocator = MemoryAllocator,
                                UsePreviousPointers = true
                            });

                        sharedTree = new SharedGroupValueTree(sharedTreeName, sharedMeasure.ValueProjection, bTree, bTree.CreateBulkInserter(), _measureFilters[i], sharedMeasure.IgnoreNulls);
                        _sharedTrees[treeKey] = sharedTree;
                    }
                    sharedTree.BindMeasure(sharedMeasure);
                    sharedMeasure.BindSharedTree(sharedTree.Tree, m_groupValues.Length);
                }
            }

            _sharedTreeMissesBefore = _sharedTrees.Count > 0 ? new long[_sharedTrees.Count] : Array.Empty<long>();

            for (int i = 0; i < _measures.Length; i++)
            {
                // Initialize all mesures
                await _measures[i].InitializeAsync(m_groupValues.Length, stateManagerClient.GetChildManager(i.ToString()), MemoryAllocator);
            }

            _tree = await stateManagerClient.GetOrCreateTree("grouping_set_1_v1",
                new FlowtideDotNet.Storage.Tree.BPlusTreeOptions<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer>()
                {
                    KeySerializer = new AggregateKeySerializer(m_groupValues.Length, MemoryAllocator),
                    ValueSerializer = new ColumnAggregateValueSerializer(_measures.Length, MemoryAllocator),
                    Comparer = new AggregateInsertComparer(m_groupValues.Length),
                    UseByteBasedPageSizes = true,
                    // Results are written into stored rows later: leaves need the room
                    InOrderSplits = false,
                    MemoryAllocator = MemoryAllocator
                });

            _temporaryTree = await stateManagerClient.GetOrCreateTree("grouping_set_1_v1_temp",
                new FlowtideDotNet.Storage.Tree.BPlusTreeOptions<ColumnRowReference, int, AggregateKeyStorageContainer, PrimitiveListValueContainer<int>>()
                {
                    KeySerializer = new AggregateKeySerializer(m_groupValues.Length, MemoryAllocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(MemoryAllocator),
                    Comparer = new AggregateInsertComparer(m_groupValues.Length),
                    UseByteBasedPageSizes = true,
                    MemoryAllocator = MemoryAllocator
                });

            _treeBulkInserter = _tree.CreateBulkInserter();
            _stagedTreeBulkInserter = null;
            _temporaryTreeBulkInserter = _temporaryTree.CreateBulkInserter();
            _treeBulkSearch = _tree.CreateBulkSearcher(new AggregateSearchComparer(m_groupValues.Length));
            if (_canUseStagedTree && m_groupDirectFields != null && m_groupDirectFields.Length > 0)
            {
                var directFields = m_groupDirectFields;
                _stagedCoordinator.SetKeyRouter(0, _tree as IBPlusTreeKeyRouter<ColumnRowReference>, batch =>
                {
                    var cols = new IColumn[directFields.Length];
                    for (int i = 0; i < directFields.Length; i++)
                    {
                        cols[i] = batch.Columns[directFields[i]];
                    }
                    return new EventBatchData(cols);
                });
            }
        }

        private void TagPreSortedData(int dataCount)
        {
            Debug.Assert(m_groupValues != null);
            if (dataCount == 0)
            {
                return;
            }
            int groupLen = m_groupValues.Length;
            _duplicateTags[0] = 0;
            int currentTag = 0;
            var prev = _preSortPrevContainer;
            var curr = _preSortCurrContainer;
            if (groupLen == 1)
            {
                var col = m_groupValues[0];
                col.GetValueAt(0, prev, default);
                for (int i = 1; i < dataCount; i++)
                {
                    col.GetValueAt(i, curr, default);
                    if (DataValueComparer.CompareTo(prev, curr) != 0)
                    {
                        currentTag++;
                    }
                    _duplicateTags[i] = currentTag;
                    var tmp = prev;
                    prev = curr;
                    curr = tmp;
                }
                return;
            }
            for (int i = 1; i < dataCount; i++)
            {
                bool same = true;
                for (int c = 0; c < groupLen; c++)
                {
                    m_groupValues[c].GetValueAt(i - 1, prev, default);
                    m_groupValues[c].GetValueAt(i, curr, default);
                    if (DataValueComparer.CompareTo(prev, curr) != 0)
                    {
                        same = false;
                        break;
                    }
                }
                if (!same)
                {
                    currentTag++;
                }
                _duplicateTags[i] = currentTag;
            }
        }

        private void SortData(int dataCount)
        {
            Debug.Assert(m_groupValues != null);
            if (m_groupValues.Length > 0)
            {
                var groupSortIndicesSpan = _groupedSortIndices.AsSpan(0, dataCount);
                var duplicateTagsSpan = _duplicateTags.AsSpan(0, dataCount);
                _batchSorter.SortDataWithTags(m_groupValues, ref groupSortIndicesSpan, ref duplicateTagsSpan);
            }
            else
            {
                for (int i = 0; i < dataCount; i++)
                {
                    _duplicateTags[i] = 0;
                }
            }
        }
    }
}
