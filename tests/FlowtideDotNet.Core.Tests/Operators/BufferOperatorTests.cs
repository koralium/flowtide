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
using FlowtideDotNet.Core.Operators.Buffer;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public class BufferOperatorTests : OperatorTestBase
    {
        protected override string StreamName { get; } = $"buffer_{Guid.NewGuid():N}";

        protected override StateManagerOptions CreateStateManagerOptions()
        {
            return new StateManagerOptions
            {
                PersistentStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() })
            };
        }

        /// <summary>Making the row view of a batch reads every value and allocates an object for each of them.</summary>
        [Fact]
        public async Task ReceivedRowsAreCountedWithoutRowEvents()
        {
            var op = new BufferOperator(new BufferRelation
            {
                Input = new ReadRelation
                {
                    NamedTable = new NamedTable { Names = ["t"] },
                    BaseSchema = new NamedStruct { Names = ["value", "unused"], Struct = new Struct { Types = [new Int64Type(), new Int64Type()] } }
                },
                Emit = [0]
            }, new ExecutionDataflowBlockOptions { MaxDegreeOfParallelism = 1 });
            await InitializeOperator(op);

            // Not in the output, so only a conversion to row events reads it
            var unused = new CountingColumn();
            var value = Column.Create(GlobalMemoryManager.Instance);
            var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance);
            for (int i = 0; i < 10; i++)
            {
                value.Add(new Int64Value(i));
                // The number of rows is counted, not the sum of the weights
                weights.Add(i % 3 - 1);
                iterations.Add(0);
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData([value, unused])));
            batch.Rent(1);

            long processed = 0;
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name.Contains(StreamName, StringComparison.Ordinal) && instrument.Name == "flowtide_events_processed")
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>((_, count, _, _) => processed += count);
            listener.Start();
            try
            {
                await foreach (var _ in op.OnRecieve(batch, 1))
                {
                    Assert.Fail("The buffer must wait for its watermark.");
                }
                Assert.Equal(0, unused.ReadCount);
                listener.RecordObservableInstruments();
                Assert.Equal(10, processed);
            }
            finally
            {
                batch.Return();
                await op.DisposeAsync();
            }
        }

        private sealed class CountingColumn : Column, IColumn
        {
            public int ReadCount { get; private set; }

            IDataValue IColumn.GetValueAt(in int index, in ReferenceSegment? child)
            {
                ReadCount++;
                return new Int64Value(index);
            }
        }
    }
}
