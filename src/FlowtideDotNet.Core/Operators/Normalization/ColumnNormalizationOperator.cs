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

using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Utils;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Operators.Normalization
{
    internal class ColumnNormalizationOperator : UnaryVertex<StreamEventBatch>, IRowStoreHostVertex
    {
        private RowStoreHandle? _rowStoreHandle;

#if DEBUG_WRITE
        private StreamWriter? allOutput;
        private bool _debugFileOpened;
#endif

        private readonly NormalizationRelation _normalizationRelation;
        private IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>? _tree;
        private readonly List<int> _keyColumns;
        private readonly List<int> _otherColumns;
        private readonly Func<EventBatchData, int, bool>? _filter;

        private ICounter<long>? _eventsCounter;
        private ICounter<long>? _eventsProcessed;

        private List<int> _emitList;
        private readonly RowStoreHostLayout? _hostLayout;
        private RowStoreHost? _host;

        public ColumnNormalizationOperator(
            NormalizationRelation normalizationRelation,
            FunctionsRegister functionsRegister,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions) : base(executionDataflowBlockOptions)
        {
            this._normalizationRelation = normalizationRelation;
            _keyColumns = normalizationRelation.KeyIndex;
            _otherColumns = [];

            if (normalizationRelation.Filter != null)
            {
                _filter = ColumnBooleanCompiler.Compile(normalizationRelation.Filter, functionsRegister);
            }

            if (normalizationRelation.EmitSet)
            {
                _emitList = normalizationRelation.Emit;
                for (int i = 0; i < normalizationRelation.Emit.Count; i++)
                {
                    if (!_keyColumns.Contains(normalizationRelation.Emit[i]))
                    {
                        _otherColumns.Add(normalizationRelation.Emit[i]);
                    }
                }
            }
            else
            {
                _emitList = new List<int>();
                for (int i = 0; i < normalizationRelation.OutputLengthWithoutRowStore; i++)
                {
                    _emitList.Add(i);
                    if (!_keyColumns.Contains(i))
                    {
                        _otherColumns.Add(i);
                    }
                }
            }
            _hostLayout = RowStoreHost.ReadLayout(normalizationRelation.RowStore, normalizationRelation.Input.OutputLength, _keyColumns, _emitList);
        }

        public override string DisplayName => "Normalize";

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
#if DEBUG_WRITE
            allOutput!.WriteLine("Checkpoint");
            await allOutput!.FlushAsync();
#endif

            if (_host != null)
            {
                await _host.BeginCheckpointAsync();
                return;
            }
            await _tree!.Commit();
        }

        public override Task BeforeSaveCheckpoint()
        {
            // The sinks are done, retired rows go with this checkpoint
            if (_host != null)
            {
                return _host.CheckpointAsync();
            }
            return Task.CompletedTask;
        }

        public override async ValueTask DisposeAsync()
        {
            if (_rowStoreHandle != null)
            {
                await _rowStoreHandle.CloseAsync();
            }
            _host?.Dispose();
            _host = null;
            await base.DisposeAsync();
#if DEBUG_WRITE
            allOutput?.Dispose();
            allOutput = null;
#endif
        }

        // Set by tests, the row store's page size and queue
        internal RowHeapOptions? RowHeapOptions { get; set; }

        public void AttachRowStoreHandle(RowStoreHandle handle)
        {
            _rowStoreHandle = handle;
        }

        private async IAsyncEnumerable<StreamEventBatch> ReceiveHosted(StreamEventBatch msg)
        {
            Debug.Assert(_host != null);
            Debug.Assert(_eventsProcessed != null);
            Debug.Assert(_eventsCounter != null);

            _eventsProcessed.Add(msg.Data.Weights.Count);
            var result = await _host.ApplyAsync(msg.Data.EventBatchData, msg.Data.Weights, _filter);
            EventBatchWeighted? inserts;
            EventBatchWeighted? deletes;
            try
            {
                (inserts, deletes) = _host.CreateBatches(msg.Data.EventBatchData, result, _emitList);
            }
            catch
            {
                // Stored and not sent, the checkpoint must not keep it
                _host.MarkFailed();
                throw;
            }
            try
            {
                if (inserts != null)
                {
                    var batch = inserts;
                    inserts = null;
                    yield return new StreamEventBatch(batch);
                }
                if (deletes != null)
                {
                    var batch = deletes;
                    deletes = null;
                    yield return new StreamEventBatch(batch);
                }
            }
            finally
            {
                if (inserts != null || deletes != null)
                {
                    // Stored and never read, no checkpoint keeps it
                    _host.MarkFailed();
                }
                Release(inserts);
                Release(deletes);
            }
            _eventsCounter.Add(msg.Data.Weights.Count);
        }

        private static void Release(EventBatchWeighted? batch)
        {
            if (batch != null)
            {
                batch.Rent(1);
                batch.Return();
            }
        }

        public override IAsyncEnumerable<StreamEventBatch> OnRecieve(StreamEventBatch msg, long time)
        {
            // Chosen at initialization, one branch per batch
            return _host != null ? ReceiveHosted(msg) : ReceivePlain(msg);
        }

        private async IAsyncEnumerable<StreamEventBatch> ReceivePlain(StreamEventBatch msg)
        {
            Debug.Assert(_eventsProcessed != null);
            Debug.Assert(_eventsCounter != null);

            var otherColumnsMemoryManager = MemoryAllocator;

            PrimitiveList<int> toEmitOffsets = new PrimitiveList<int>(otherColumnsMemoryManager);
            PrimitiveList<int> weights = new PrimitiveList<int>(otherColumnsMemoryManager);
            PrimitiveList<uint> iterations = new PrimitiveList<uint>(otherColumnsMemoryManager);

            PrimitiveList<int> deleteBatchKeyOffsets = new PrimitiveList<int>(otherColumnsMemoryManager);
            List<IColumn> deleteBatchColumns = new List<IColumn>();

            for (int i = 0; i < _otherColumns.Count; i++)
            {
                deleteBatchColumns.Add(Column.Create(otherColumnsMemoryManager));
            }

            _eventsProcessed.Add(msg.Data.Weights.Count);
            for (int i = 0; i < msg.Data.Weights.Count; i++)
            {
                var weight = msg.Data.Weights[i];
                var iteration = msg.Data.Iterations[i];

                var columnRef = new ColumnRowReference() { referenceBatch = msg.Data.EventBatchData, RowIndex = i };

                if (weight > 0)
                {
                    if (_filter != null)
                    {
                        if (_filter(msg.Data.EventBatchData, i))
                        {
                            await Upsert(i, columnRef, toEmitOffsets, weights, deleteBatchKeyOffsets, deleteBatchColumns);
                        }
                        else
                        {
                            await Delete(columnRef, deleteBatchKeyOffsets, deleteBatchColumns);
                        }
                    }
                    else
                    {
                        await Upsert(i, columnRef, toEmitOffsets, weights, deleteBatchKeyOffsets, deleteBatchColumns);
                    }
                }
                else
                {
                    await Delete(columnRef, deleteBatchKeyOffsets, deleteBatchColumns);
                }
            }

            for (int i = 0; i < toEmitOffsets.Count; i++)
            {
                iterations.Add(0);
            }

            if (weights.Count > 0)
            {
                IColumn[] columns = new IColumn[_emitList.Count];
                bool shouldDisposeOffsets = true;
                for (int i = 0; i < _emitList.Count; i++)
                {
                    columns[i] = ColumnWithOffset.CreateFlattened(msg.Data.EventBatchData.Columns[_emitList[i]], toEmitOffsets, MemoryAllocator, out var offsetUsed);
                    if (offsetUsed)
                    {
                        shouldDisposeOffsets = false;
                    }
                }
                if (shouldDisposeOffsets)
                {
                    toEmitOffsets.Dispose();
                }

                var outputBatch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(columns)));
#if DEBUG_WRITE
                foreach (var o in outputBatch.Events)
                {
                    allOutput!.WriteLine($"{o.Weight} {o.ToJson()}");
                }
                await allOutput!.FlushAsync();
#endif

                yield return outputBatch;
            }


            if (deleteBatchKeyOffsets.Count > 0)
            {
                PrimitiveList<int> deleteWeights = new PrimitiveList<int>(otherColumnsMemoryManager);
                PrimitiveList<uint> deleteIterations = new PrimitiveList<uint>(otherColumnsMemoryManager);

                for (int i = 0; i < deleteBatchKeyOffsets.Count; i++)
                {
                    deleteWeights.Add(-1);
                    deleteIterations.Add(0);
                }
                bool shouldDisposeOffsets = true;
                IColumn[] deleteColumns = new IColumn[_emitList.Count];
                for (int i = 0; i < _keyColumns.Count; i++)
                {
                    var emitIndex = _emitList.IndexOf(_keyColumns[i]);
                    if (emitIndex >= 0)
                    {
                        deleteColumns[emitIndex] = ColumnWithOffset.CreateFlattened(msg.Data.EventBatchData.Columns[_keyColumns[i]], deleteBatchKeyOffsets, MemoryAllocator, out var offsetUsed);
                        if (offsetUsed)
                        {
                            shouldDisposeOffsets = false;
                        }
                    }
                }
                if (shouldDisposeOffsets)
                {
                    deleteBatchKeyOffsets.Dispose();
                }
                for (int i = 0; i < _otherColumns.Count; i++)
                {
                    var emitIndex = _emitList.IndexOf(_otherColumns[i]);
                    if (emitIndex >= 0)
                    {
                        deleteColumns[emitIndex] = deleteBatchColumns[i];
                    }
                }

                var outputBatch = new StreamEventBatch(new EventBatchWeighted(deleteWeights, deleteIterations, new EventBatchData(deleteColumns)));
#if DEBUG_WRITE
                foreach (var o in outputBatch.Events)
                {
                    allOutput!.WriteLine($"{o.Weight} {o.ToJson()}");
                }
                await allOutput!.FlushAsync();
#endif
                yield return outputBatch;
            }
            else
            {
                for (int i = 0; i < deleteBatchColumns.Count; i++)
                {
                    deleteBatchColumns[i].Dispose();
                }
            }
            _eventsCounter.Add(msg.Data.Weights.Count);
        }

        private async Task Delete(ColumnRowReference columnRef, PrimitiveList<int> deleteBatchKeyOffsets, List<IColumn> deleteBatchColumns)
        {
            var (operation, _) = await _tree!.RMW(
                    in columnRef,
                    in columnRef,
                    (input, current, found) =>
                    {
                        if (found)
                        {
                            deleteBatchKeyOffsets.Add(input.RowIndex);
                            for (int k = 0; k < _otherColumns.Count; k++)
                            {
                                deleteBatchColumns[k].Add(current.referenceBatch.Columns[k].GetValueAt(current.RowIndex, default));
                            }
                            return (default, GenericWriteOperation.Delete);
                        }
                        return (default, GenericWriteOperation.None);
                    });
        }

        private async Task Upsert(
            int index,
            ColumnRowReference columnRef,
            PrimitiveList<int> toEmitOffsets,
            PrimitiveList<int> weights,
            PrimitiveList<int> deleteBatchKeyOffsets,
            List<IColumn> deleteBatchColumns)
        {
            var (operation, _) = await _tree!.RMW(
                    in columnRef,
                    in columnRef,
                    (input, current, found) =>
                    {
                        if (found)
                        {
                            // Compare here
                            for (int i = 0; i < _otherColumns.Count; i++)
                            {
                                var compareResult = DataValueComparer.Instance.Compare(
                                    input.referenceBatch.Columns[_otherColumns[i]].GetValueAt(input.RowIndex, default),
                                    current.referenceBatch.Columns[i].GetValueAt(current.RowIndex, default));

                                if (compareResult != 0)
                                {
                                    // Did not match, add the current to the delete batch
                                    deleteBatchKeyOffsets.Add(input.RowIndex);
                                    for (int k = 0; k < _otherColumns.Count; k++)
                                    {
                                        deleteBatchColumns[k].Add(current.referenceBatch.Columns[k].GetValueAt(current.RowIndex, default));
                                    }
                                    return (input, GenericWriteOperation.Upsert);
                                }
                            }
                            return (current, GenericWriteOperation.None);
                        }
                        return (input, GenericWriteOperation.Upsert);
                    });

            if (operation == GenericWriteOperation.Upsert)
            {
                toEmitOffsets.Add(index);
                weights.Add(1);
            }
        }

        protected override async Task InitializeOrRestore(IStateManagerClient stateManagerClient)
        {
#if DEBUG_WRITE
            if (!Directory.Exists("debugwrite"))
                {
                    Directory.CreateDirectory("debugwrite");
                }
            if (allOutput == null)
            {
                // Closed on dispose, a recovering stream appends
                allOutput = new StreamWriter($"debugwrite/{StreamName}_{Name}.alloutput.txt", append: _debugFileOpened);
                if (_debugFileOpened)
                {
                    allOutput.WriteLine("Restart");
                    allOutput.Flush();
                }
                _debugFileOpened = true;
            }
            else
            {
                allOutput.WriteLine("Restart");
                allOutput.Flush();
            }
#endif
            Logger.InitializingNormalizationOperator(StreamName, Name);
            if (_eventsCounter == null)
            {
                _eventsCounter = Metrics.CreateCounter<long>("events");
            }
            if (_eventsProcessed == null)
            {
                _eventsProcessed = Metrics.CreateCounter<long>("events_processed");
            }

            if (_hostLayout != null)
            {
                // Rows are stored behind references, by key
                if (_rowStoreHandle != null)
                {
                    // A fetch that is reading the store ends first
                    await _rowStoreHandle.CloseAsync();
                }
                _host?.Dispose();
                _host = null;
                // A row that is not added leaves, also at weight zero
                _host = await RowStoreHost.CreateAsync(stateManagerClient, "input_keyed", "rows", _hostLayout, new RowStoreOptions() { Mode = RowStoreMode.Keyed, Heap = RowHeapOptions ?? new RowHeapOptions() { WriteQueueCapacity = _rowStoreHandle?.WriteQueuePages ?? 16 } }, MemoryAllocator, zeroWeightDeletes: true);
                // Fetches may read the store from here on
                _rowStoreHandle?.Open(_host);
                return;
            }
            _tree = await stateManagerClient.GetOrCreateTree("input",
                new BPlusTreeOptions<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>()
                {
                    Comparer = new NormalizeTreeComparer(_normalizationRelation.KeyIndex),
                    KeySerializer = new NormalizeKeyStorageSerializer(_normalizationRelation.KeyIndex, MemoryAllocator),
                    ValueSerializer = new NormalizeValueSerializer(_otherColumns, MemoryAllocator),
                    UseByteBasedPageSizes = true,
                    MemoryAllocator = MemoryAllocator
                });
        }
    }
}
