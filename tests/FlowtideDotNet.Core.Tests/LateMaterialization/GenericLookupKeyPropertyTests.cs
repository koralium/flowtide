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
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Sources.Generic;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class GenericLookupKeyPropertyTests
{
    public sealed class UppercaseKeyRow
    {
        public string __KEY { get; set; } = "";
        public string Payload { get; set; } = "";
    }

    private sealed class LookupSource : GenericDataSourceAsync<UppercaseKeyRow>
    {
        public override TimeSpan? DeltaLoadInterval => null;

        public override IAsyncEnumerable<FlowtideGenericObject<UppercaseKeyRow>> FullLoadAsync()
            => new[] { new FlowtideGenericObject<UppercaseKeyRow>("pk-1", new UppercaseKeyRow { __KEY = "upper-1", Payload = "payload-1" }, 1, false) }.ToAsyncEnumerable();

        public override IAsyncEnumerable<FlowtideGenericObject<UppercaseKeyRow>> DeltaLoadAsync(long lastWatermark)
            => Array.Empty<FlowtideGenericObject<UppercaseKeyRow>>().ToAsyncEnumerable();

        public ValueTask<UppercaseKeyRow?> LookupStoredAsync() => LookupRow("pk-1");
    }

    private sealed class WatermarkSink : EgressVertex<StreamEventBatch>
    {
        public WatermarkSink() : base(new ExecutionDataflowBlockOptions()) { }

        public TaskCompletionSource ReceivedWatermark { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override string DisplayName => "lookup test sink";

        protected override Task OnRecieve(StreamEventBatch msg, long time) => Task.CompletedTask;

        protected override Task OnWatermark(Watermark watermark)
        {
            ReceivedWatermark.TrySetResult();
            return Task.CompletedTask;
        }

        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;

        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;

        public override Task Compact() => Task.CompletedTask;

        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class SinkFactory(WatermarkSink sink) : RegexConnectorSinkFactory("*")
    {
        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions) => sink;

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    [Fact]
    public async Task UnoptimizedGenericLookupPreservesUppercaseKeyProperty()
    {
        var source = new LookupSource();
        var sink = new WatermarkSink();
        var connectors = new ConnectorManager();
        connectors.AddCustomSource("items", _ => source);
        connectors.AddSink(new SinkFactory(sink));
        var read = new ReadRelation()
        {
            NamedTable = new NamedTable() { Names = ["items"] },
            BaseSchema = new NamedStruct()
            {
                Names = ["__KEY", "Payload"],
                Struct = new Struct() { Types = [new StringType(), new StringType()] }
            }
        };
        var plan = new Plan()
        {
            Relations =
            [
                new WriteRelation()
                {
                    Input = read,
                    NamedObject = new NamedTable() { Names = ["dest"] },
                    TableSchema = new NamedStruct()
                    {
                        Names = ["__KEY", "Payload"],
                        Struct = new Struct() { Types = [new StringType(), new StringType()] }
                    }
                }
            ]
        };
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        await using var stream = new FlowtideBuilder("unoptimized-lookup-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.Off)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage })
            .Build();

        await stream.StartAsync();
        await sink.ReceivedWatermark.Task.WaitAsync(TimeSpan.FromSeconds(15));
        var lookedUp = await source.LookupStoredAsync();

        Assert.NotNull(lookedUp);
        Assert.Equal("upper-1", lookedUp.__KEY);
        Assert.Equal("payload-1", lookedUp.Payload);
    }
}
