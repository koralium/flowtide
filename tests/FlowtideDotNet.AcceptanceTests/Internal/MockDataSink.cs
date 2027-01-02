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
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.AcceptanceTests.Internal
{
    internal class MockDataSink : WriteBaseOperator
    {
        private readonly WriteRelation writeRelation;
        private readonly Action<EventBatchData> onDataChange;
        private readonly Action<int>? onChangeRowsReceived;
        private int crashOnCheckpointCount;
        private int _checkpointsBeforeCrash;
        private bool watermarkRecieved = false;
        private Action<Watermark> onWatermark;
        private EventBatchData? _lastSentBatch;

        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? _tree;

#if DEBUG_WRITE
        // Debug data
        private TextWriter? allInput;
        private bool _debugFileOpened;
#endif

        private int _deleteFailCount;
        private readonly Action<long>? _onCheckpointDone;
        private readonly Action<long>? _onCompact;
        private readonly Action<long>? _onCommitVersion;
        private long _lastCheckpointDone = -1;

        public MockDataSink(
            WriteRelation writeRelation,
            ExecutionDataflowBlockOptions executionDataflowBlockOptions,
            Action<EventBatchData> onDataChange,
            int crashOnCheckpointCount,
            Action<Watermark> onWatermark,
            int checkpointsBeforeCrash = 0,
            int deleteFailCount = 0,
            Action<int>? onChangeRowsReceived = null,
            Action<long>? onCheckpointDone = null,
            Action<long>? onCompact = null,
            Action<long>? onCommitVersion = null) : base(executionDataflowBlockOptions)
        {
            this.writeRelation = writeRelation;
            this.onDataChange = onDataChange;
            this.crashOnCheckpointCount = crashOnCheckpointCount;
            this.onWatermark = onWatermark;
            _checkpointsBeforeCrash = checkpointsBeforeCrash;
            _deleteFailCount = deleteFailCount;
            this.onChangeRowsReceived = onChangeRowsReceived;
            _onCheckpointDone = onCheckpointDone;
            _onCompact = onCompact;
            _onCommitVersion = onCommitVersion;
        }

        public override string DisplayName => "Mock Data Sink";

#if DEBUG_WRITE
        public override async ValueTask DisposeAsync()
        {
            await base.DisposeAsync();
            allInput?.Dispose();
            allInput = null;
        }
#endif

        public override Task CheckpointDone(long checkpointVersion)
        {
            _lastCheckpointDone = checkpointVersion;
            _onCheckpointDone?.Invoke(checkpointVersion);
            return base.CheckpointDone(checkpointVersion);
        }

        public override Task CommitVersion(long version)
        {
            _onCommitVersion?.Invoke(version);
            return base.CommitVersion(version);
        }

        public override Task Compact()
        {
            // Reports the version Compact ran for, a sink commits here.
            _onCompact?.Invoke(_lastCheckpointDone);
            return Task.CompletedTask;
        }

        public override Task DeleteAsync()
        {
            if (_deleteFailCount > 0)
            {
                // Simulates a storage delete that fails transiently, or permanently when the
                // count is set higher than the retry budget.
                _deleteFailCount--;
                throw new InvalidOperationException("Simulated delete failure");
            }
            return Task.CompletedTask;
        }

        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
#if DEBUG_WRITE
            if (allInput != null)
            {
                allInput.WriteLine("Restart");
            }
            else
            {
                // Closed on dispose, a recovering stream appends
                allInput = TextWriter.Synchronized(new StreamWriter($"debugwrite/{StreamName}-{Name}.sink.txt", append: _debugFileOpened));
                if (_debugFileOpened)
                {
                    allInput.WriteLine("Restart");
                }
                _debugFileOpened = true;
            }
#endif
            // One from a run that failed released nothing in this one
            watermarkRecieved = false;
            _tree = await stateManagerClient.GetOrCreateTree("sink", new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
            {
                Comparer = new ColumnComparer(writeRelation.OutputLength),
                KeySerializer = new ColumnStoreSerializer(writeRelation.OutputLength, MemoryAllocator),
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(MemoryAllocator),
                MemoryAllocator = MemoryAllocator,
                UseByteBasedPageSizes = true
            });
        }

        protected override Task OnWatermark(Watermark watermark)
        {
            watermarkRecieved = true;
            if (onWatermark != null)
            {
                onWatermark(watermark);
            }
            return base.OnWatermark(watermark);
        }

        protected override async Task OnCheckpoint(long checkpointTime)
        {
            if (crashOnCheckpointCount > 0)
            {
                if (_checkpointsBeforeCrash > 0)
                {
                    _checkpointsBeforeCrash--;
                }
                else
                {
                    crashOnCheckpointCount--;
                    throw new CrashException("Crash on checkpoint");
                }
            }

            Debug.Assert(_tree != null);

            Column[] columns = new Column[writeRelation.OutputLength];

            for (int i = 0; i < writeRelation.OutputLength; i++)
            {
                columns[i] = new Column(MemoryAllocator);
            }

            using var iterator = _tree.CreateIterator();
            await iterator.SeekFirst();

            long rowCount = 0;
            await foreach (var page in iterator)
            {
                foreach (var kv in page)
                {
                    if (kv.Value < 0)
                    {
                        Assert.Fail("Row exist in sink with negaive weight: " + kv.Key.ToString());
                    }
                    rowCount += kv.Value;
                    for (int i = 0; i < kv.Key.referenceBatch.Columns.Count; i++)
                    {
                        var val = kv.Key.referenceBatch.Columns[i].GetValueAt(kv.Key.RowIndex, default);
                        for (int x = 0; x < kv.Value; x++)
                        {
                            columns[i].Add(val);
                        }
                    }
                }
            }

            Logger.LogDebug("Mock sink checkpoint with {rowCount} rows, publishes data: {publish}", rowCount, watermarkRecieved);

            var newData = new EventBatchData(columns);

            if (_lastSentBatch != null && watermarkRecieved)
            {
                _lastSentBatch.Dispose();
            }

            _lastSentBatch = newData;

            await _tree.Commit();

            if (watermarkRecieved)
            {
                onDataChange(newData);
                watermarkRecieved = false;
            }

        }

        protected override async Task OnRecieve(StreamEventBatch msg, long time)
        {
            Logger.LogDebug("Mock sink recieved batch with {count} rows", msg.Data.Weights.Count);
            // Counts the change stream so a test can assert re-emission.
            onChangeRowsReceived?.Invoke(msg.Data.Weights.Count);
#if DEBUG_WRITE
            allInput!.WriteLine("New batch");
            foreach (var e in msg.Events)
            {
                allInput!.WriteLine($"{e.Weight} {e.ToJson()}");
            }
            await allInput.FlushAsync();
#endif
            Debug.Assert(_tree != null);
            for (int i = 0; i < msg.Data.Weights.Count; i++)
            {
                var rowRef = new ColumnRowReference() { referenceBatch = msg.Data.EventBatchData, RowIndex = i };
                var weight = msg.Data.Weights[i];
                await _tree.RMWNoResult(in rowRef, in weight, (input, current, exist) =>
                {
                    if (exist)
                    {
                        var newWeight = current + input;
                        if (newWeight == 0)
                        {
                            return (newWeight, GenericWriteOperation.Delete);
                        }
                        return (newWeight, GenericWriteOperation.Upsert);
                    }
                    return (input, GenericWriteOperation.Upsert);
                });
            }
        }
    }
}
