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
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore.ObjectConverter;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Immutable;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests
{
    /// <summary>
    /// Base class for testing operators
    /// </summary>
    public abstract class OperatorTestBase : IDisposable
    {
        private TaskCompletionSource? _taskCompletion;
        private StateManagerSync<StreamState>? _stateManager;
        private Meter? _operatorMemoryMeter;
        internal FunctionsRegister FunctionsRegister { get; private set; }

        /// <summary>Stream name in the metrics, a test that reads counters needs a name of its own.</summary>
        protected virtual string StreamName => "stream";

        public OperatorTestBase()
        {
            FunctionsRegister = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(FunctionsRegister);
        }

        public async Task InitializeOperator(IStreamVertex @operator)
        {
            await InitializeOperatorCore(@operator, wireEgressFunctions: true);
        }

        /// <summary>
        /// Initializes the operator but leaves the egress checkpoint done callbacks
        /// unwired, the state a starting stream is in when messages from a running peer
        /// arrive before the stream finished starting.
        /// </summary>
        public async Task InitializeOperatorWithoutWiring(IStreamVertex @operator)
        {
            await InitializeOperatorCore(@operator, wireEgressFunctions: false);
        }

        /// <summary>
        /// Options for the state manager, the default shares one storage directory per process.
        /// </summary>
        protected virtual StateManagerOptions CreateStateManagerOptions()
        {
            return new StateManagerOptions();
        }

        private async Task InitializeOperatorCore(IStreamVertex @operator, bool wireEgressFunctions)
        {
            @operator.Setup("stream", "1");
            @operator.CreateBlock();
            @operator.Link();

            var statemanagermeter = new Meter("statemanager");
            _stateManager = new StateManagerSync<StreamState>(CreateStateManagerOptions(), NullLoggerFactory.Instance, statemanagermeter, "stream", GlobalMemoryManager.Instance);
            await _stateManager.InitializeAsync();
            if (wireEgressFunctions)
            {
                await ReinitializeOperator(@operator);
            }
            else
            {
                await InitializeVertex(@operator);
            }
        }

        public async Task ReinitializeOperator(IStreamVertex @operator)
        {
            await InitializeVertex(@operator);

            if (@operator is IStreamEgressVertex egressVertex)
            {
                egressVertex.SetCheckpointDoneFunction((name, lockingEvent) =>
                {
                    if (_taskCompletion != null)
                    {
                        _taskCompletion.SetResult();
                    }
                }, (name, lockingEvent) => { });
            }
        }

        private async Task InitializeVertex(IStreamVertex @operator)
        {
            if (_stateManager == null)
            {
                throw new InvalidOperationException("State manager is not initialized");
            }

            var metrics = new StreamMetrics(StreamName);
            var vertexHandler = new VertexHandler(
                "stream",
                "1",
                (time, version) =>
                {

                },
                (p1, p2, t) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter("1", () => ""),
                _stateManager.GetOrCreateClient("1"),
                new LoggerFactory(),
                new OperatorMemoryManager("stream", "op", _operatorMemoryMeter ??= new Meter("stream"), new StreamMemoryManager("stream")),
                (exception, version) => Task.CompletedTask);
            await @operator.Initialize("1", 0, 0, vertexHandler, null);
        }

        // Saves the storage checkpoint, as a stream does after a barrier
        public async Task SaveCheckpoint()
        {
            if (_stateManager != null)
            {
                await _stateManager.CheckpointAsync();
            }
        }

        // Restores the state manager to the last saved checkpoint (rolling back uncommitted pages)
        public async Task RestoreStateManager()
        {
            if (_stateManager != null)
            {
                await _stateManager.InitializeAsync();
            }
        }

        protected IStateManagerClient GetStateClient(string name = "1")
        {
            if (_stateManager == null)
            {
                throw new InvalidOperationException("State manager is not initialized");
            }
            return _stateManager.GetOrCreateClient(name);
        }

        public void ClearCache()
        {
            if (_stateManager != null)
            {
                _stateManager.ClearCache();
            }
        }

        public async Task SendWatermarkInitialize(ITargetBlock<IStreamEvent> target, IReadOnlySet<string> watermarkNames)
        {
            await target.SendAsync(new InitWatermarksEvent(watermarkNames));
        }

        public async Task SendDataBatchWithWeightOne<T>(ITargetBlock<IStreamEvent> target, IEnumerable<T> data)
        {
            var converter = BatchConverter.GetBatchConverter(typeof(T));
            var eventBatch = converter.ConvertToEventBatch(data, GlobalMemoryManager.Instance);

            PrimitiveList<int> weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            PrimitiveList<uint> iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance);

            var dataCount = data.Count();

            for(int i = 0; i < dataCount; i++)
            {
                weights.Add(1);
                iterations.Add(0);
            }

            await target.SendAsync(new StreamMessage<StreamEventBatch>(new StreamEventBatch(new Core.ColumnStore.EventBatchWeighted(weights, iterations, eventBatch)), 1));
        }

        public async Task SendCheckpoint(ITargetBlock<IStreamEvent> target, long checkpointTime)
        {
            _taskCompletion = new TaskCompletionSource();
            await target.SendAsync(new Checkpoint(checkpointTime, checkpointTime + 1, 1));
        }

        public async Task SendWatermark(ITargetBlock<IStreamEvent> target, IReadOnlyDictionary<string, AbstractWatermarkValue> values)
        {
            await target.SendAsync(new Watermark(values.ToImmutableDictionary()));
        }

        /// <summary>
        /// This method only functions if testing an egress operator
        /// </summary>
        /// <returns></returns>
        public async Task EgressWaitForCheckpointDone()
        {
            if (_taskCompletion != null)
            {
                await _taskCompletion.Task;
            }
        }

        public void Dispose()
        {
            if (_stateManager != null)
            {
                _stateManager.Dispose();
                _operatorMemoryMeter?.Dispose();
                _operatorMemoryMeter = null;
            }
            
        }
    }
}
