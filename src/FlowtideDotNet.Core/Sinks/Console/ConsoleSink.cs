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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Sinks
{
    internal class ConsoleSink : EgressVertex<StreamEventBatch>
    {
        private readonly WriteRelation writeRelation;
        private IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? _tree;
        private IObjectState<bool>? _initialDataSent;
        private bool _hasRows;
        private readonly ChangedKeyCheckpoint _rowsCheckpoint = new ChangedKeyCheckpoint();

        public ConsoleSink(WriteRelation writeRelation, ExecutionDataflowBlockOptions executionDataflowBlockOptions) : base(executionDataflowBlockOptions)
        {
            this.writeRelation = writeRelation;
        }

        public override string DisplayName => "Console";

        // Replaced by tests
        protected virtual TextWriter Output => Console.Out;

        public override Task Compact()
        {
            return Task.CompletedTask;
        }

        public override Task DeleteAsync()
        {
            return Task.CompletedTask;
        }

        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            // Not "tree": older versions open that one without clearing it, and would print the saved rows at every start
            _tree = await stateManagerClient.GetOrCreateTree("waiting_rows", new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
            {
                Comparer = new ColumnComparer(writeRelation.OutputLength),
                KeySerializer = new ColumnStoreSerializer(writeRelation.OutputLength, MemoryAllocator),
                MemoryAllocator = MemoryAllocator,
                UseByteBasedPageSizes = true,
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(MemoryAllocator)
            });
            _initialDataSent = await stateManagerClient.GetOrCreateObjectStateAsync<bool>("initialDataSent");
            // Rows that waited for their watermark at the checkpoint still wait
            _hasRows = await _rowsCheckpoint.Restore(_tree, stateManagerClient, restoreTime);
        }

        protected override async Task<object> OnCheckpoint(long checkpointTime)
        {
            Debug.Assert(_tree != null);
            Debug.Assert(_initialDataSent != null);

            if (!_initialDataSent.Value)
            {
                await WriteData();
                // Saved, or a new process prints waiting rows at its first checkpoint
                _initialDataSent.Value = true;
                await _initialDataSent.Commit();
            }
            // Rows can have cancelled each other out
            _hasRows = _hasRows && await _tree.HasKeys();
            await _rowsCheckpoint.Commit(_tree, _hasRows, CurrentCheckpointId);
            return new object();
        }

        protected override async Task OnWatermark(Watermark watermark)
        {
            await WriteData();
        }

        private async Task WriteData()
        {
            Debug.Assert(_tree != null);

            var consoleTable = new ConsoleTable(writeRelation.TableSchema.Names.Prepend("Weight").ToArray());
            consoleTable.Options.OutputTo = Output;

            using var iterator = _tree.CreateIterator();
            await iterator.SeekFirst();

            using NativeBufferWriter memoryStream = new NativeBufferWriter(MemoryAllocator);
            Utf8JsonWriter writer = new Utf8JsonWriter(memoryStream);


            int count = 0;
            await foreach (var page in iterator)
            {
                foreach (var kv in page)
                {
                    var vals = new object[writeRelation.TableSchema.Names.Count + 1];
                    vals[0] = kv.Value;

                    for (int i = 0; i < writeRelation.TableSchema.Names.Count; i++)
                    {
                        kv.Key.referenceBatch.Columns[i].WriteToJson(in writer, kv.Key.RowIndex);
                        await writer.FlushAsync();
                        vals[i + 1] = Encoding.UTF8.GetString(memoryStream.WrittenSpan);
                        memoryStream.Reset();
                        writer.Reset();
                    }

                    consoleTable.AddRow(vals);
                    count++;

                    if (count > 100)
                    {
                        consoleTable.Write(Format.Default);
                        consoleTable.Rows.Clear();
                        count = 0;
                    }
                }
            }
            consoleTable.Write(Format.Default);
            consoleTable.Rows.Clear();
            await _tree.Clear();
            _hasRows = false;
        }


        protected override async Task OnRecieve(StreamEventBatch msg, long time)
        {
            Debug.Assert(_tree != null);

            _hasRows |= msg.Data.Count > 0;
            for (int i = 0; i < msg.Data.Count; i++)
            {
                var row = new ColumnRowReference()
                {
                    referenceBatch = msg.Data.EventBatchData,
                    RowIndex = i
                };

                await _tree.RMWNoResult(row, msg.Data.Weights[i], (input, existing, found) =>
                {
                    if (found)
                    {
                        existing += input;
                        if (existing == 0)
                        {
                            return (existing, GenericWriteOperation.Delete);
                        }
                        return (existing, GenericWriteOperation.Upsert);
                    }
                    return (input, GenericWriteOperation.Upsert);
                });
            }
        }
    }
}
