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
using FlowtideDotNet.Connector.Files.Internal.XmlFiles.XmlParsers;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Threading.Tasks.Dataflow;
using System.Xml;

namespace FlowtideDotNet.Connector.Files.Internal.XmlFiles
{
    internal class XmlFileDataSource : ReadBaseOperator
    {
        private readonly XmlFileInternalOptions _fileOptions;
        private readonly ReadRelation _readRelation;
        private IFlowtideXmlParser _parser;
        private readonly string _watermarkName;
        private int[] _emitList;
        private readonly IDataValue?[] _extraValues;

        private IObjectState<long>? _batchNumber;
        private IObjectState<Dictionary<string, string>>? _customState;

        private Task? _deltaLoadTask;
        private object _deltaLock = new object();


        public XmlFileDataSource(XmlFileInternalOptions fileOptions, ReadRelation readRelation, DataflowBlockOptions options) : base(options)
        {
            _fileOptions = fileOptions;
            this._readRelation = readRelation;
            _watermarkName = readRelation.NamedTable.DotSeperated;

            _parser = new SchemaToParsers().ParseElement(fileOptions.ElementName, fileOptions.XmlSchema);

            var extraColumns = _fileOptions.ExtraColumns;

            // One entry per output column: an element field, or below zero an extra column
            var emitList = new List<int>();
            int elementFields = _fileOptions.FlowtideSchema.Names.Count - extraColumns.Count;
            int outputs = readRelation.EmitSet ? readRelation.Emit.Count : readRelation.BaseSchema.Names.Count;
            for (int i = 0; i < outputs; i++)
            {
                var columnName = readRelation.BaseSchema.Names[readRelation.EmitSet ? readRelation.Emit[i] : i];
                int found = -1;
                // An element field wins over a same-named extra column
                for (int j = 0; j < elementFields && found < 0; j++)
                {
                    if (columnName.Equals(_fileOptions.FlowtideSchema.Names[j], StringComparison.OrdinalIgnoreCase))
                    {
                        found = j;
                    }
                }
                if (found < 0)
                {
                    int extra = extraColumns.FindIndex(x => columnName.Equals(x.ColumnName, StringComparison.OrdinalIgnoreCase));
                    if (extra < 0)
                    {
                        throw new InvalidOperationException($"Column {columnName} not found in schema");
                    }
                    found = -(extra + 1);
                }
                emitList.Add(found);
            }

            _emitList = emitList.ToArray();
            _extraValues = new IDataValue?[extraColumns.Count];
        }

        public override string DisplayName => $"XmlFile({_watermarkName})";

        public override Task DeleteAsync()
        {
            return Task.CompletedTask;
        }

        public override Task OnTrigger(string triggerName, object? state)
        {
            if (triggerName == "delta_load")
            {
                lock (_deltaLock)
                {
                    if (_deltaLoadTask == null)
                    {
                        _deltaLoadTask = RunTask(HandleDelta)
                            .ContinueWith((t) =>
                            {
                                lock (_deltaLock)
                                {
                                    _deltaLoadTask = null;
                                }
                            });
                    }
                }
            }
            return Task.CompletedTask;
        }

        private async Task HandleDelta(IngressOutput<StreamEventBatch> output, object? state)
        {
            Debug.Assert(_batchNumber != null);
            Debug.Assert(_customState != null);
            Debug.Assert(_customState.Value != null);
            Debug.Assert(_fileOptions.DeltaGetNextFiles != null);

            await output.EnterCheckpointLock();

            var nextBatchId = _batchNumber.Value + 1;

            if (_fileOptions.BeforeBatch != null)
            {
                await _fileOptions.BeforeBatch(nextBatchId, _customState.Value, _fileOptions.FileStorage);
            }

            var files = (await _fileOptions.DeltaGetNextFiles(_fileOptions.FileStorage, _batchNumber.Value, _customState.Value)).ToList();
            
            if(files.Count == 0)
            {
                // Nothing new, the checkpoint lock is given back
                output.ExitCheckpointLock();
                return;
            }
            bool sentData = false;
            Column[] columns = new Column[_emitList.Length];
            for (int i = 0; i < _emitList.Length; i++)
            {
                columns[i] = Column.Create(MemoryAllocator);
            }
            var weights = new PrimitiveList<int>(MemoryAllocator);
            var iterations = new PrimitiveList<uint>(MemoryAllocator);

            foreach (var file in files)
            {
                using var stream = await _fileOptions.FileStorage.OpenRead(file);

                if (stream == null)
                {
                    throw new InvalidOperationException($"File {file} not found");
                }

                using var reader = XmlReader.Create(stream, new XmlReaderSettings()
                {
                    Async = true
                });

                while (await reader.ReadAsync())
                {
                    if (reader.LocalName.Equals(_fileOptions.ElementName, StringComparison.OrdinalIgnoreCase))
                    {
                        var val = await _parser.Parse(reader);

                        var structValue = val as StructValue?;
                        // An extra column's value is asked once per row
                        Array.Clear(_extraValues);
                        for (int i = 0; i < _emitList.Length; i++)
                        {
                            int source = _emitList[i];
                            if (source < 0)
                            {
                                int extra = -(source + 1);
                                _extraValues[extra] ??= _fileOptions.ExtraColumns[extra].GetValueFunction(file, nextBatchId, _customState.Value);
                                columns[i].Add(_extraValues[extra]!);
                            }
                            else if (structValue.HasValue)
                            {
                                columns[i].Add(structValue.Value.GetAt(source));
                            }
                            else
                            {
                                columns[i].Add(NullValue.Instance);
                            }
                        }

                        weights.Add(1);
                        iterations.Add(0);

                        if (weights.Count >= 100)
                        {
                            sentData = true;
                            await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(columns))));
                            weights = new PrimitiveList<int>(MemoryAllocator);
                            iterations = new PrimitiveList<uint>(MemoryAllocator);
                            columns = new Column[_emitList.Length];
                            for (int i = 0; i < _emitList.Length; i++)
                            {
                                columns[i] = Column.Create(MemoryAllocator);
                            }
                        }
                    }
                }
            }

            if (weights.Count > 0)
            {
                sentData = true;
                await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(columns))));
            }
            else
            {
                weights.Dispose();
                iterations.Dispose();
                for (int i = 0; i < columns.Length; i++)
                {
                    columns[i].Dispose();
                }
            }

            _batchNumber.Value = nextBatchId;

            if (sentData)
            {
                await output.SendWatermark(new Base.Watermark(_watermarkName, LongWatermarkValue.Create(_batchNumber.Value)));
                ScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
            }
            output.ExitCheckpointLock();

        }

        protected override Task<IReadOnlySet<string>> GetWatermarkNames()
        {
            return Task.FromResult<IReadOnlySet<string>>(new HashSet<string>() { _watermarkName });
        }

        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            _batchNumber = await stateManagerClient.GetOrCreateObjectStateAsync<long>("batchNumber");
            _customState = await stateManagerClient.GetOrCreateObjectStateAsync<Dictionary<string, string>>("customState");

            if (_customState.Value == null)
            {
                _customState.Value = new Dictionary<string, string>();
            }
        }

        protected override async Task OnCheckpoint(long checkpointTime)
        {
            Debug.Assert(_batchNumber != null);
            Debug.Assert(_customState != null);

            await _batchNumber.Commit();
            await _customState.Commit();
        }

        protected override async Task SendInitial(IngressOutput<StreamEventBatch> output)
        {
            Debug.Assert(_batchNumber != null);
            Debug.Assert(_customState != null);
            Debug.Assert(_customState.Value != null);

            if (_batchNumber.Value > 0)
            {
                if (_fileOptions.DeltaGetNextFiles != null)
                {
                    await RegisterTrigger("delta_load", _fileOptions.DeltaInterval);
                }
                return;
            }

            await output.EnterCheckpointLock();

            _batchNumber.Value = 1;
            if (_fileOptions.BeforeBatch != null)
            {
                await _fileOptions.BeforeBatch(_batchNumber.Value, _customState.Value, _fileOptions.FileStorage);
            }

            var files = await _fileOptions.GetInitialFiles(_fileOptions.FileStorage, _customState.Value);

            Column[] columns = new Column[_emitList.Length];
            for (int i = 0; i < _emitList.Length; i++)
            {
                columns[i] = Column.Create(MemoryAllocator);
            }
            var weights = new PrimitiveList<int>(MemoryAllocator);
            var iterations = new PrimitiveList<uint>(MemoryAllocator);

            foreach (var initialFile in files)
            {
                using var stream = await _fileOptions.FileStorage.OpenRead(initialFile);

                if (stream == null)
                {
                    throw new InvalidOperationException($"File {initialFile} not found");
                }

                var reader = XmlReader.Create(stream, new XmlReaderSettings()
                {
                    Async = true
                });

                while (await reader.ReadAsync())
                {
                    if (reader.LocalName.Equals(_fileOptions.ElementName, StringComparison.OrdinalIgnoreCase))
                    {
                        var val = await _parser.Parse(reader);

                        var structValue = val as StructValue?;
                        // An extra column's value is asked once per row
                        Array.Clear(_extraValues);
                        for (int i = 0; i < _emitList.Length; i++)
                        {
                            int source = _emitList[i];
                            if (source < 0)
                            {
                                int extra = -(source + 1);
                                _extraValues[extra] ??= _fileOptions.ExtraColumns[extra].GetValueFunction(initialFile, _batchNumber.Value, _customState.Value);
                                columns[i].Add(_extraValues[extra]!);
                            }
                            else if (structValue.HasValue)
                            {
                                columns[i].Add(structValue.Value.GetAt(source));
                            }
                            else
                            {
                                columns[i].Add(NullValue.Instance);
                            }
                        }
                        weights.Add(1);
                        iterations.Add(0);

                        if (weights.Count >= 100)
                        {
                            await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(columns))));
                            weights = new PrimitiveList<int>(MemoryAllocator);
                            iterations = new PrimitiveList<uint>(MemoryAllocator);
                            columns = new Column[_emitList.Length];
                            for (int i = 0; i < _emitList.Length; i++)
                            {
                                columns[i] = Column.Create(MemoryAllocator);
                            }
                        }
                    }
                }
            }

            if (weights.Count > 0)
            {
                await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(columns))));
            }
            else
            {
                weights.Dispose();
                iterations.Dispose();
                for (int i = 0; i < columns.Length; i++)
                {
                    columns[i].Dispose();
                }
            }

            await output.SendWatermark(new Base.Watermark(_watermarkName, LongWatermarkValue.Create(1)));
            ScheduleCheckpoint(TimeSpan.FromMilliseconds(1));

            if (_fileOptions.DeltaGetNextFiles != null)
            {
                await RegisterTrigger("delta_load", _fileOptions.DeltaInterval);
            }

            output.ExitCheckpointLock();
        }
    }
}
