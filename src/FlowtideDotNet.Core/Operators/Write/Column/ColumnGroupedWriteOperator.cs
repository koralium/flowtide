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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Operators.Write.Column
{
    public abstract partial class ColumnGroupedWriteOperator : EgressVertex<StreamEventBatch>
    {
        private readonly ExecutionMode m_executionMode;
        private readonly WriteRelation m_writeRelation;
        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>? m_tree;
        // Keys changed since the last send, key columns only
        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>? m_modified;
        private IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>? _modifiedInserter;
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
        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>? m_existingData;
        private bool m_hasModified;
        // The output tree is written a batch at a time
        private IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>? _treeInserter;
        private MergeJoinInsertComparer? _treeInsertComparer;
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

        public ColumnGroupedWriteOperator(ExecutionMode executionMode, WriteRelation writeRelation, ExecutionDataflowBlockOptions executionDataflowBlockOptions) : base(executionDataflowBlockOptions)
        {
            this.m_executionMode = executionMode;
            this.m_writeRelation = writeRelation;
            _treeColumnCount = writeRelation.OutputLength;
            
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
            m_hasSentInitialData = await stateManagerClient.GetOrCreateObjectStateAsync<bool>("initialDataSent");

            m_primaryKeyColumns = await GetPrimaryKeyColumns();
            var treeKeyColumns = TreeKeyColumns(m_primaryKeyColumns);
            _treeKeyColumns = treeKeyColumns;
            await CheckTreeLayout(stateManagerClient);
            CreateFetchers();

            m_tree = await stateManagerClient.GetOrCreateTree("output",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>()
                {
                    Comparer = _treeInsertComparer = new MergeJoinInsertComparer(treeKeyColumns, _treeColumnCount),
                    ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                    KeySerializer = new ColumnStoreSerializer(_treeColumnCount, MemoryAllocator),
                    MemoryAllocator = MemoryAllocator,
                    UseByteBasedPageSizes = true
                });

            _treeInserter = m_tree.CreateBulkInserter();
            _treeSorter = new BatchSorter(_treeInsertComparer.ColumnOrder.Count);
            _treeSortColumns = new IColumn[_treeInsertComparer.ColumnOrder.Count];

            m_modified = await stateManagerClient.GetOrCreateTree("temporary",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>()
                {
                    Comparer = new ColumnComparer(treeKeyColumns.Count),
                    ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                    KeySerializer = new ColumnStoreSerializer(treeKeyColumns.Count, MemoryAllocator),
                    MemoryAllocator = MemoryAllocator,
                    UseByteBasedPageSizes = true
                });
            _modifiedInserter = m_modified.CreateBulkInserter();
            _keyColumns = new IColumn[treeKeyColumns.Count];
            Array.Fill<IColumn>(_keyColumns, AlwaysNullColumn.Instance);
            _keyBatch = new EventBatchData(_keyColumns);
            // The changed keys are gone, nothing waits to be sent
            m_hasModified = false;
            await m_modified.Clear();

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
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>()
                {
                    Comparer = new WriteTreeInsertComparer(m_primaryKeyColumns.Select(x => new KeyValuePair<int, ReferenceSegment?>(x, default)).ToList(), m_writeRelation.OutputLength),
                    ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                    KeySerializer = new ColumnStoreSerializer(m_writeRelation.OutputLength, MemoryAllocator),
                    MemoryAllocator = MemoryAllocator,
                    UseByteBasedPageSizes = true
                });
                await UpsertExistingData();
            }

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
            await DrainBackgroundSendFromLastRun();
            DisposeFetchers();
            await base.DisposeAsync();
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
                await SendData();
            }
        }

        protected override async Task OnCheckpoint(long checkpointTime)
        {
            Debug.Assert(m_hasSentInitialData != null);
            Debug.Assert(m_tree != null);
            if (UsesBackgroundSend)
            {
                await WaitForBackgroundSend();
            }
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
                using var searcher = m_tree.CreateFirstMatchBulkSearcher(new WriteTreeBulkSearchComparer(_treeKeyColumns!));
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

        private static async IAsyncEnumerable<ColumnRowReference> IteratePerRow(IBPlusTreeIterator<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>> iterator)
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

        protected ValueTask<(bool found, ColumnRowReference key)> GetExistingDataRow(ColumnRowReference e)
        {
            Debug.Assert(m_hasSentInitialData != null);
            if (m_existingData != null && !m_hasSentInitialData.Value && FetchExistingData)
            {
                return m_existingData.GetKey(e);
            }
            return ValueTask.FromResult((false, default(ColumnRowReference)));
        }

        private async Task SendData()
        {
            Debug.Assert(m_modified != null);
            Debug.Assert(m_hasSentInitialData != null);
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

        protected override async Task OnRecieve(StreamEventBatch msg, long time)
        {
            Debug.Assert(m_tree != null);
            Debug.Assert(m_modified != null);

            var received = msg.Data.EventBatchData;
            if (_fetchRelation == null)
            {
                RowRefGuard.ThrowIfPresent(received, this);
            }
            var weights = msg.Data.Weights;
            m_hasRowsSinceWatermark = true;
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
            // Rows without weight change nothing and are left out
            int active = 0;
            for (int i = 0; i < count; i++)
            {
                if (weights[i] != 0)
                {
                    _batchSorted[active++] = i;
                }
            }
            if (active == 0)
            {
                return;
            }
            m_hasModified = true;
            // A column of only nulls gets real rows to insert
            var owned = RowStoreHost.WithoutAlwaysNullColumns(received, count, MemoryAllocator, out var batch);
            try
            {
                for (int i = 0; i < count; i++)
                {
                    // The inserter wants every row, its index is its key
                    _batchKeys[i] = new ColumnRowReference() { referenceBatch = batch, RowIndex = i };
                    _batchWeights[i] = weights[i];
                }
                for (int i = 0; i < _treeSortColumns.Length; i++)
                {
                    _treeSortColumns[i] = batch.Columns[_treeInsertComparer!.ColumnOrder[i]];
                }
                Sort(_treeSorter!, _treeSortColumns, _batchSorted, _batchTags, active);
                await _treeInserter!.ApplyBatch(_batchKeys, _batchWeights, active, _batchSorted, _batchTags, new WriteWeightMutator(_treeColumnCount), batch.GetByteSize() + active * sizeof(int));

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
                // The rows are in key order already, equal keys lie together
                KeyTags(_keyColumns, _batchSorted, _modifiedTags, active);
                await _modifiedInserter!.ApplyBatch(_modifiedKeys, _modifiedMarks, active, _batchSorted, _modifiedTags, new ChangedKeyMutator(_keyColumns.Length), _keyBatch!.GetByteSize() + active * sizeof(int));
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
