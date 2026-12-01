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
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Operators.LateMaterialization
{
    // Keeps input columns in a row store of its own
    internal class StoreDataColumnsOperator : UnaryVertex<StreamEventBatch>, IRowStoreHostVertex
    {
        private readonly StoreDataColumnsRelation _relation;
        private readonly RowStoreHostLayout _layout;
        private readonly int[] _keptColumns;
        private RowStoreHandle? _rowStoreHandle;
        private RowContentStore? _store;
        private readonly DeferredInsertBuffer _defer = new DeferredInsertBuffer();
        private uint _pendingIteration;
        private ICounter<long>? _eventsCounter;
        private ICounter<long>? _eventsProcessed;

        public StoreDataColumnsOperator(StoreDataColumnsRelation relation, ExecutionDataflowBlockOptions executionDataflowBlockOptions) : base(executionDataflowBlockOptions)
        {
            if (relation.RowStore == null)
            {
                throw new InvalidOperationException("A store data columns relation has no row store, the stream builder places one or takes the relation out.");
            }
            if (relation.EmitSet)
            {
                throw new InvalidOperationException($"Row store '{relation.RowStore.Name}' has an emit, a store of its own sends its kept columns and the reference.");
            }
            _relation = relation;
            int inputLength = relation.Input.OutputLength;
            var stored = relation.RowStore.StoredColumns;
            var kept = new List<int>();
            for (int i = 0; i < inputLength; i++)
            {
                if (!stored.Contains(i))
                {
                    kept.Add(i);
                }
            }
            var positions = new List<int>(stored.Count);
            for (int i = 0; i < stored.Count; i++)
            {
                if (stored[i] < 0 || stored[i] >= inputLength || stored.IndexOf(stored[i]) != i)
                {
                    throw new InvalidOperationException($"Row store '{relation.RowStore.Name}' stores input column {stored[i]}, the input has {inputLength} columns and each is stored once.");
                }
                positions.Add(i);
            }
            _keptColumns = kept.ToArray();
            // Rows are told apart by what they keep and store
            _layout = new RowStoreHostLayout(inputLength, kept, kept, stored.ToList())
            {
                DeferredPositions = stored.ToList(),
                StoredColumnOfPosition = positions
            };
        }

        public override string DisplayName => "Store data columns";

        // Set by tests, the row store's page size and queue
        internal RowHeapOptions? RowHeapOptions { get; set; }

        internal RowContentStore? StoreForTests => _store;

        // Set by tests: every batch is gathered before it is stored
        internal static readonly AsyncLocal<bool> GatherAlwaysForTests = new AsyncLocal<bool>();

        internal static long GatheredBatchesForTests;

        // Read when the operator is made, in the test's own flow
        private readonly bool _gatherAlways = GatherAlwaysForTests.Value;

        public void AttachRowStoreHandle(RowStoreHandle handle)
        {
            _rowStoreHandle = handle;
        }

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
            Debug.Assert(_store != null);
            if (_defer.HasPending)
            {
                // OnCheckpointFlush always runs before OnCheckpoint
                throw new InvalidOperationException("Rows wait to be stored at a checkpoint, OnCheckpointFlush should have stored them.");
            }
            await _store.BeginCheckpointAsync();
        }

        public override Task BeforeSaveCheckpoint()
        {
            // The sinks are done, retired rows go with this checkpoint
            Debug.Assert(_store != null);
            return _store.CheckpointAsync();
        }

        protected override async Task InitializeOrRestore(IStateManagerClient stateManagerClient)
        {
            if (_eventsCounter == null)
            {
                _eventsCounter = Metrics.CreateCounter<long>("events");
            }
            if (_eventsProcessed == null)
            {
                _eventsProcessed = Metrics.CreateCounter<long>("events_processed");
            }
            if (_rowStoreHandle != null)
            {
                // A fetch that is reading the store ends first
                await _rowStoreHandle.CloseAsync();
            }
            _store?.Dispose();
            _store = null;
            // Rows gathered before a restore are sent again by the input
            _defer.ReturnPending();
            var heap = RowHeapOptions ?? new RowHeapOptions() { WriteQueueCapacity = _rowStoreHandle?.WriteQueuePages ?? 16 };
            _store = await RowContentStore.CreateAsync(stateManagerClient, "identities", "rows", _layout, heap, MemoryAllocator, _relation.Keyed);
            _rowStoreHandle?.Open(_store);
        }

        public override async ValueTask DisposeAsync()
        {
            if (_rowStoreHandle != null)
            {
                await _rowStoreHandle.CloseAsync();
            }
            _store?.Dispose();
            _store = null;
            _defer.ReturnPending();
            await base.DisposeAsync();
        }

        public override IAsyncEnumerable<StreamEventBatch> OnRecieve(StreamEventBatch msg, long time)
        {
            if (_defer.Buffering || _gatherAlways)
            {
                return BufferBatch(msg);
            }
            return Store(msg.Data);
        }

        // Inserts that scatter over the index are gathered and stored together
        private async IAsyncEnumerable<StreamEventBatch> BufferBatch(StreamEventBatch msg)
        {
            if (msg.Data.Weights.Count == 0)
            {
                yield break;
            }
            // Batches from different loop iterations must not merge
            if (_defer.HasPending && msg.Data.Iterations[0] != _pendingIteration)
            {
                await foreach (var batch in FlushPending())
                {
                    yield return batch;
                }
            }
            _pendingIteration = msg.Data.Iterations[0];
            if (_gatherAlways)
            {
                Interlocked.Increment(ref GatheredBatchesForTests);
            }
            if (_defer.Add(msg.Data))
            {
                await foreach (var batch in FlushPending())
                {
                    yield return batch;
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushPending()
        {
            if (!_defer.HasPending)
            {
                yield break;
            }
            var combined = _defer.TakePending(MemoryAllocator);
            try
            {
                await foreach (var batch in Store(combined))
                {
                    yield return batch;
                }
            }
            finally
            {
                combined.Return();
            }
        }

        // Rows must have their references before a checkpoint or watermark passes
        protected override IAsyncEnumerable<StreamEventBatch> OnCheckpointFlush()
        {
            return FlushPending();
        }

        protected override IAsyncEnumerable<StreamEventBatch> OnLockingEventPrepare()
        {
            return FlushPending();
        }

        protected override async IAsyncEnumerable<StreamEventBatch> OnWatermark(Watermark watermark)
        {
            await foreach (var batch in FlushPending())
            {
                yield return batch;
            }
            _defer.ExitBuffering();
        }

        private async IAsyncEnumerable<StreamEventBatch> Store(EventBatchWeighted data)
        {
            Debug.Assert(_store != null);
            Debug.Assert(_eventsProcessed != null);
            Debug.Assert(_eventsCounter != null);
            int count = data.Count;
            _eventsProcessed.Add(count);

            var references = Column.Create(MemoryAllocator);
            try
            {
                await _store.ApplyAsync(data.EventBatchData, data.Weights, references);
            }
            catch
            {
                references.Dispose();
                throw;
            }
            _defer.OnBatchApplied(_store.LastWrites, _store.LastLeafHits);
            var columns = new IColumn[_keptColumns.Length + 1];
            for (int i = 0; i < _keptColumns.Length; i++)
            {
                columns[i] = data.EventBatchData.Columns[_keptColumns[i]];
            }
            columns[_keptColumns.Length] = references;
            _eventsCounter.Add(count);
            yield return new StreamEventBatch(new EventBatchWeighted(data.Weights, data.Iterations, new EventBatchData(columns)));
        }
    }
}
