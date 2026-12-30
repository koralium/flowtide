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
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Operators.Exchange;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging.Abstractions;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Exchange
{
    public class SubstreamReadWatermarkTests : OperatorTestBase
    {
        private const int TargetId = 1;

        private sealed class EventsHandler(IEnumerable<IStreamEvent> events) : ISubstreamCommunicationHandler
        {
            private IReadOnlyList<SubstreamEventData>? _events = events.Select(x => new SubstreamEventData { ExchangeTargetId = TargetId, StreamEvent = x }).ToList();

            public Task<IReadOnlyList<SubstreamEventData>> FetchData(IReadOnlySet<int> targetIds, int numberOfEvents, CancellationToken cancellationToken)
            {
                return Task.FromResult(Interlocked.Exchange(ref _events, null) ?? Array.Empty<SubstreamEventData>());
            }

            public void Initialize(
                Func<IReadOnlySet<int>, int, CancellationToken, Task<IReadOnlyList<SubstreamEventData>>> getDataFunction,
                Func<RecoveryWave, Task> callFailAndRecover,
                Func<long, long, bool, RecoveryWave, Task<SubstreamInitializeResponse>> initializeFromTarget,
                Func<long, long, bool, Task> callRecieveCheckpointDone)
            {
            }

            public Task SendFailAndRecover(RecoveryWave wave) => Task.CompletedTask;
            public Task<SubstreamInitializeResponse> SendInitializeRequest(long restoreVersion, long checkpointEpoch, bool cleanHandoff, RecoveryWave wave, CancellationToken cancellationToken) => Task.FromResult(new SubstreamInitializeResponse(false, true, restoreVersion));
            public Task SendCheckpointDone(long checkpointVersion, long targetCheckpointEpoch, bool coversPeerStopBarrier) => Task.CompletedTask;
            public void InitializeDurabilityClaims(Func<long, int, long, RecoveryWave, long, long, bool, Task> callReceiveDurabilityClaim)
            {
            }

            public Task SendDurabilityClaim(long version, int radius, long initVersion, RecoveryWave wave, long senderCheckpointEpoch, long targetCheckpointEpoch, bool requestReply, CancellationToken cancellationToken) => Task.CompletedTask;
        }

        private static StreamMessage<StreamEventBatch> Data()
        {
            var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance) { 1 };
            var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance) { 0 };
            var column = Column.Create(GlobalMemoryManager.Instance);
            column.Add(new Int64Value(1));
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData([column])));
            // The reader returns the claim it got from the sender
            batch.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
        }

        private static Watermark SourceWatermark(long batchId)
        {
            return new Watermark("source", new LongWatermarkValue(5) { BatchID = batchId });
        }

        /// <summary>
        /// The same watermark can also reach a join over a path without this read.
        /// </summary>
        [Fact]
        public async Task WatermarkFromAnotherSubstreamKeepsItsBatchId()
        {
            var handler = new EventsHandler(
            [
                new InitWatermarksEvent(new HashSet<string> { "source" }),
                Data(), SourceWatermark(3), Data(), SourceWatermark(3), Data(), SourceWatermark(4)
            ]);
            var point = new SubstreamCommunicationPoint(NullLogger.Instance, "a", "b", handler);
            var reader = new SubstreamReadOperator(point, new SubstreamExchangeReferenceRelation { SubStreamName = "b", ExchangeTargetId = TargetId }, new DataflowBlockOptions());
            var received = new BufferBlock<IStreamEvent>();
            reader.LinkTo(received, new DataflowLinkOptions());
            await InitializeOperator(reader);
            ((IStreamIngressVertex)reader).SetDependenciesDoneFunction(_ => { });
            try
            {
                reader.DoLockingEvent(new InitWatermarksEvent());

                var batchIds = new List<long>();
                while (batchIds.Count < 3)
                {
                    var ev = await received.ReceiveAsync(TimeSpan.FromSeconds(30));
                    if (ev is Watermark watermark)
                    {
                        batchIds.Add(watermark.Watermarks["source"].BatchID);
                    }
                    else if (ev is StreamMessage<StreamEventBatch> message)
                    {
                        message.Data.Return();
                    }
                }
                Assert.Equal([3L, 3L, 4L], batchIds);
            }
            finally
            {
                reader.Complete();
                try { await reader.Completion.WaitAsync(TimeSpan.FromSeconds(10)); }
                catch (OperationCanceledException) { }
                await reader.DisposeAsync();
            }
        }
    }
}
