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

using FlowtideDotNet.Base.Exceptions;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Metrics.Internal;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class UnaryVertexWatermarkFaultTests
    {
        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("test"), new TagList(), () => "test");
            public IStateManagerClient StateClient => null!;
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => null!;
            public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
            public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
        }

        // Emits more batches on a watermark than the bound holds, as a buffer flush does
        private sealed class WatermarkFlushVertex : UnaryVertex<string>
        {
            public const int Bound = 2;
            public const int FlushCount = 6;
            public readonly TaskCompletionSource BoundReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            public WatermarkFlushVertex() : base(new ExecutionDataflowBlockOptions { BoundedCapacity = Bound })
            {
            }

            public override string DisplayName => "test";

            public override IAsyncEnumerable<string> OnRecieve(string msg, long time)
            {
                return EmptyAsyncEnumerable<string>.Instance;
            }

            protected override async IAsyncEnumerable<string> OnWatermark(Watermark watermark)
            {
                for (int i = 0; i < FlushCount; i++)
                {
                    if (i == Bound - 1)
                    {
                        // The next item fills the output, nothing downstream drains it
                        BoundReached.TrySetResult();
                    }
                    yield return $"row{i}";
                }
                await Task.CompletedTask;
            }

            public override Task OnCheckpoint() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        [Fact]
        public async Task FaultCompletesVertexWhileWatermarkOutputIsFull()
        {
            var vertex = new WatermarkFlushVertex();
            // Downstream already stopped, as when a dispose faults every block
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            ((IDataflowBlock)downstream).Fault(new BlockStopException("downstream stopped"));

            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            await vertex.SendAsync(new Watermark("w", LongWatermarkValue.Create(1)));
            await vertex.BoundReached.Task.WaitAsync(TimeSpan.FromSeconds(10));

            vertex.Fault(new BlockStopException("The stream was disposed."));

            // A faulted vertex must finish, the dispose awaits its completion
            var finished = await Task.WhenAny(vertex.Completion, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(finished == vertex.Completion, "The faulted vertex never completed, its watermark handler still waits for output space");
        }
    }
}
