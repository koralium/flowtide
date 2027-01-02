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
    public class FixedPointRestartTests
    {
        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("test"), new TagList(), () => "test");
            public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => null!;
            public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
            public Task FailAndRollback(Exception? exception = null, long? restoreVersion = default) => Task.CompletedTask;
        }

        private sealed class PassThroughVertex() : FixedPointVertex<string>(new ExecutionDataflowBlockOptions { BoundedCapacity = 100 })
        {
            public override string DisplayName => "test";

            public override bool NoReadSourceInLoop() => true;

            protected override async IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnIngressRecieve(string data, long time)
            {
                await Task.CompletedTask;
                yield return new KeyValuePair<int, StreamMessage<string>>(0, new StreamMessage<string>(data, time));
            }

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnFeedbackRecieve(string data, long time) => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;

            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        }

        private static async Task Start(PassThroughVertex vertex)
        {
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);
            await vertex.IngressTarget.SendAsync(new InitWatermarksEvent(new HashSet<string> { "users" }));
        }

        /// <summary>
        /// A loop sends its watermark on with the next checkpoint, the one from a run that failed belongs to rows that were rolled back.
        /// </summary>
        [Fact]
        public async Task WatermarkOfAFailedRunIsNotSentAfterTheRestart()
        {
            var vertex = new PassThroughVertex();
            var egress = new BufferBlock<IStreamEvent>();
            vertex.Setup("stream", "op");
            vertex.EgressSource.LinkTo(egress, new DataflowLinkOptions());
            vertex.LoopSource.LinkTo(vertex.FeedbackTarget, new DataflowLinkOptions());
            var timeout = TimeSpan.FromSeconds(10);

            await Start(vertex);
            Assert.IsType<InitWatermarksEvent>(await egress.ReceiveAsync(timeout));
            await vertex.IngressTarget.SendAsync(new Watermark("users", LongWatermarkValue.Create(2)));
            // Comes out when the watermark has been handled
            await vertex.IngressTarget.SendAsync(new StreamMessage<string>("a", 1));
            Assert.IsType<StreamMessage<string>>(await egress.ReceiveAsync(timeout));

            await Start(vertex);
            Assert.IsType<InitWatermarksEvent>(await egress.ReceiveAsync(timeout));
        }
    }
}
