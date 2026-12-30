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
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics.Internal;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class IngressRestartWatermarkTests
    {
        private sealed class Source(AbstractWatermarkValue value, Action? initialize = null, Func<IngressOutput<string>, Task>? sendFirst = null) : IngressVertex<string>(new DataflowBlockOptions())
        {
            public bool SendsInitialData { get; set; } = true;

            public Task SendDataWithoutWatermark() => RunTask(async (output, _) =>
            {
                await output.EnterCheckpointLock();
                await output.SendAsync("data");
                output.ExitCheckpointLock();
            });

            public override string DisplayName => "source";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;

            protected override async Task SendInitial(IngressOutput<string> output)
            {
                await output.EnterCheckpointLock();
                if (sendFirst != null)
                {
                    await sendFirst(output);
                }
                if (SendsInitialData)
                {
                    await output.SendAsync("data");
                }
                await output.SendWatermark(new Watermark("source", value));
                output.ExitCheckpointLock();
            }

            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string> { "source" });

            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
            {
                initialize?.Invoke();
                return Task.CompletedTask;
            }

            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class Sink() : EgressVertex<string>(new ExecutionDataflowBlockOptions())
        {
            public BufferBlock<Watermark> Watermarks { get; } = new BufferBlock<Watermark>();

            public override string DisplayName => "sink";

            protected override Task OnWatermark(Watermark watermark)
            {
                Watermarks.Post(watermark);
                return Task.CompletedTask;
            }

            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task OnRecieve(string msg, long time) => Task.CompletedTask;
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class CustomValue(int typeId) : AbstractWatermarkValue<CustomValue>
        {
            public override int TypeId => typeId;
            public override int Compare(CustomValue? other) => other == null ? 1 : 0;
        }

        private sealed class CustomValueSerializer(int typeId) : IWatermarkSerializer
        {
            public void Serialize(AbstractWatermarkValue value, IBufferWriter<byte> writer) { }
            public AbstractWatermarkValue Deserialize(ref SequenceReader<byte> reader) => new CustomValue(typeId);
        }

        private static Engine.DataflowStream BuildStream(Source source, Sink sink, ReservoirPersistentStorage storage)
        {
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            return new DataflowStreamBuilder("restart-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();
        }

        private static async Task<long> ReceiveBatchId(Sink sink)
        {
            var watermark = await sink.Watermarks.ReceiveAsync(TimeSpan.FromSeconds(30));
            return watermark.Watermarks["source"].BatchID;
        }

        /// <summary>
        /// A running substream compares the watermark of a restarted source with the one from before the restart.
        /// </summary>
        [Fact]
        public async Task ValueRepeatedAfterARestartGetsTheNextBatchId()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var sink = new Sink();
            await using var stream = BuildStream(new Source(LongWatermarkValue.Create(10)), sink, storage);

            for (int run = 0; run < 3; run++)
            {
                await stream.StartAsync();
                Assert.Equal(run, await ReceiveBatchId(sink));
                await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(30));
            }
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(false, 0)]
        public async Task FirstWatermarkAfterARestartCoversDataFromBeforeIt(bool dataAfterWatermark, long expectedBatchId)
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var source = new Source(LongWatermarkValue.Create(10));
            var sink = new Sink();
            await using var stream = BuildStream(source, sink, storage);
            await stream.StartAsync();
            Assert.Equal(0, await ReceiveBatchId(sink));
            if (dataAfterWatermark)
            {
                await source.SendDataWithoutWatermark();
            }
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(30));

            source.SendsInitialData = false;
            await stream.StartAsync();

            Assert.Equal(expectedBatchId, await ReceiveBatchId(sink));
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(30));
        }

        [Theory]
        [InlineData(2000, false)]
        [InlineData(2001, true)]
        public async Task SourceCanRegisterAWatermarkTypeUntilItSendsIt(int typeId, bool registerInSendInitial)
        {
            Assert.False(WatermarkSerializeFactory.TryGetWatermarkSerializer(typeId, out _));
            void Register() => WatermarkSerializeFactory.RegisterWatermarkType(typeId, new CustomValueSerializer(typeId));
            var client = new ObjectStateClientStub();
            var saved = await client.GetOrCreateObjectStateAsync<SentWatermarks>("sent_watermarks");
            saved.Value = new SentWatermarks { Values = { ["source"] = new SentWatermarks.SentValue { TypeId = typeId, BatchId = 7 } } };
            using var meter = new Meter("restart");
            var handler = new VertexHandler("restart", "source", (_, _) => { }, (_, _, _) => Task.CompletedTask, new FlowtideMeter(meter, new TagList(), () => "source"), client, NullLoggerFactory.Instance, null!, (_, _) => Task.CompletedTask);
            var source = new Source(new CustomValue(typeId), registerInSendInitial ? null : Register, async output =>
            {
                await output.SendWatermark(new Watermark("other", LongWatermarkValue.Create(1)));
                if (registerInSendInitial)
                {
                    Register();
                }
            });
            var received = new BufferBlock<IStreamEvent>();
            source.LinkTo(received, new DataflowLinkOptions());
            source.CreateBlock();
            source.Link();

            await source.Initialize("source", 1, 2, handler, null);
            await source.InitializationCompleted().WaitAsync(TimeSpan.FromSeconds(30));

            Assert.IsType<Watermark>(await received.ReceiveAsync(TimeSpan.FromSeconds(30)));
            Assert.IsType<StreamMessage<string>>(await received.ReceiveAsync(TimeSpan.FromSeconds(30)));
            var watermark = Assert.IsType<Watermark>(await received.ReceiveAsync(TimeSpan.FromSeconds(30)));
            Assert.Equal(8, watermark.Watermarks["source"].BatchID);
            source.Complete();
            await source.DisposeAsync();
        }
    }
}
