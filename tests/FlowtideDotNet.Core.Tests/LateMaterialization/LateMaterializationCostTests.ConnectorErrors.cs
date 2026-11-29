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

using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Storage.StateManager;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public async Task AutoOnStorageWithoutStoresAsksNoSink()
    {
        var sinks = new SinksThatCountKeyQuestions();
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(sinks);
        var builder = new FlowtideBuilder("keys-auto-nostore-" + Guid.NewGuid().ToString("N"))
            .AddPlan(Write(FourJoins(Wide("fact", 8)), 13), false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.Auto)
            .WithStateOptions(new StateManagerOptions());

        await using var stream = builder.Build();

        Assert.Equal(0, sinks.Asked);
        Assert.Contains("cannot hold row stores", builder.LateMaterializationReport!.Skipped);
    }

    [Fact]
    public async Task AutoOnStorageWithoutStoresBuildsWhenALookupWouldFail()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(new SinksThatCountKeyQuestions() { Fails = true });
        var builder = new FlowtideBuilder("keys-auto-nostore-fail-" + Guid.NewGuid().ToString("N"))
            .AddPlan(Write(FourJoins(Wide("fact", 8)), 13), false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.Auto)
            .WithStateOptions(new StateManagerOptions());

        await using var stream = builder.Build();

        Assert.NotNull(stream);
    }
}

public partial class LateMaterializationCostTests
{
    private sealed class SourcesThatFailInTheAnalysis : RegexConnectorSourceFactory
    {
        private readonly bool _fails;

        public SourcesThatFailInTheAnalysis(bool fails) : base("*")
        {
            _fails = fails;
        }

        public override bool CanHandle(FlowtideDotNet.Substrait.Relations.ReadRelation readRelation)
        {
            if (_fails && new System.Diagnostics.StackTrace().ToString().Contains("LateMaterializationPass"))
            {
                throw new System.IO.IOException("a transient network error");
            }
            return base.CanHandle(readRelation);
        }

        public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(FlowtideDotNet.Substrait.Relations.ReadRelation readRelation, FlowtideDotNet.Core.Compute.IFunctionsRegister functionsRegister, System.Threading.Tasks.Dataflow.DataflowBlockOptions dataflowBlockOptions)
            => new FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialSource(readRelation, new FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialTable(readRelation.NamedTable.DotSeperated, readRelation.BaseSchema.Names.Count), functionsRegister);

        public override FlowtideDotNet.Core.Lineage.TableLineageMetadata GetLineageMetadata(FlowtideDotNet.Substrait.Relations.ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(FlowtideDotNet.Substrait.Relations.ReadRelation readRelation) => ["k"];
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AConnectorErrorInTheAnalysisDoesNotBuildWithoutStores(bool fails)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new SourcesThatFailInTheAnalysis(fails));
        connectors.AddSink(new RunnableSinks());
        using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions() { FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider() });
        var builder = new FlowtideBuilder("keys-analysis-error-" + Guid.NewGuid().ToString("N"))
            .AddPlan(Write(FourJoins(Wide("fact", 8)), 13), false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.Auto)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 80, MinCachePageCount = 80 });

        FlowtideDotNet.Base.Engine.DataflowStream? stream = null;
        var error = Record.Exception(() => stream = builder.Build());
        if (stream != null)
        {
            await stream.DisposeAsync();
        }

        Assert.True(error != null || (builder.LateMaterializationReport!.Admitted > 0 && builder.LateMaterializationReport.Skipped.Length == 0), "built without stores: " + builder.LateMaterializationReport?.Skipped);
    }
}

public partial class LateMaterializationCostTests
{
    private sealed class SourcesThatAddAKeyToAStoredRead : RegexConnectorSourceFactory
    {
        public SourcesThatAddAKeyToAStoredRead() : base("*")
        {
        }

        public override FlowtideDotNet.Substrait.Relations.Relation ModifyPlan(FlowtideDotNet.Substrait.Relations.ReadRelation readRelation)
        {
            readRelation.BaseSchema.Names.Add("__key");
            readRelation.BaseSchema.Struct!.Types.Add(new FlowtideDotNet.Substrait.Type.StringType());
            return readRelation;
        }

        public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(FlowtideDotNet.Substrait.Relations.ReadRelation readRelation, FlowtideDotNet.Core.Compute.IFunctionsRegister functionsRegister, System.Threading.Tasks.Dataflow.DataflowBlockOptions dataflowBlockOptions)
            => throw new NotSupportedException();

        public override FlowtideDotNet.Core.Lineage.TableLineageMetadata GetLineageMetadata(FlowtideDotNet.Substrait.Relations.ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);
    }

    [Fact]
    public void AStoredReadKeepsItsColumnsWhenItsConnectorAddsAKey()
    {
        var read = new FlowtideDotNet.Substrait.Relations.ReadRelation()
        {
            NamedTable = new FlowtideDotNet.Substrait.Type.NamedTable() { Names = ["t"] },
            BaseSchema = new FlowtideDotNet.Substrait.Type.NamedStruct()
            {
                Names = ["a", "b", "c"],
                Struct = new FlowtideDotNet.Substrait.Type.Struct() { Types = [new FlowtideDotNet.Substrait.Type.StringType(), new FlowtideDotNet.Substrait.Type.StringType(), new FlowtideDotNet.Substrait.Type.StringType()] }
            },
            RowStore = new FlowtideDotNet.Substrait.Relations.RowStoreDefinition() { Name = "s", StoredColumns = [1, 2] }
        };
        var connectors = new ConnectorManager();
        connectors.AddSource(new SourcesThatAddAKeyToAStoredRead());

        new ConnectorPlanModifyVisitor(connectors).VisitPlan(new FlowtideDotNet.Substrait.Plan() { Relations = [read] });

        Assert.Equal(2, read.OutputLength);
        Assert.Equal(3, read.OutputLengthWithoutRowStore);
    }
}
