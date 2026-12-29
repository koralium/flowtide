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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class ValuedAccountingAuditTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private sealed class KeyedSources : RegexConnectorSourceFactory
    {
        public KeyedSources() : base("*") { }

        public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSource(readRelation, new DifferentialTable(readRelation.NamedTable.DotSeperated, readRelation.BaseSchema.Names.Count), functionsRegister);

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation)
            => readRelation.NamedTable.DotSeperated.StartsWith("plain") ? null : ["k"];
    }

    private sealed class Sinks : RegexConnectorSinkFactory
    {
        public Sinks() : base("*") { }

        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation) => null;

        public override FlowtideDotNet.Base.Vertices.IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSink();

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    private static ReadRelation Table(string name, int payload, SubstraitBaseType type)
    {
        var names = new List<string>() { "k" };
        var types = new List<SubstraitBaseType>() { new Int64Type() };
        for (int i = 0; i < payload; i++)
        {
            names.Add("c" + i);
            types.Add(type);
        }
        return new ReadRelation()
        {
            NamedTable = new NamedTable() { Names = [name] },
            BaseSchema = new NamedStruct() { Names = names, Struct = new Struct() { Types = types } }
        };
    }

    private static Relation Join(Relation left, ReadRelation right)
    {
        return new MergeJoinRelation()
        {
            Left = left,
            Right = right,
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(left.OutputLength)],
            Emit = [0, 1]
        };
    }

    [Theory]
    [InlineData(1, 20)]
    [InlineData(128, 30)]
    public async Task ACastOfNullInAProjectMustNotBeCountedAsAValuedColumn(int minimumSaving, int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());

        var project = new ProjectRelation()
        {
            Input = Table("plain_src", 0, new Int64Type()),
            Expressions = [new CastExpression() { Expression = new NullLiteral(), Type = new StringType() }],
            Emit = [0, 1]
        };
        Relation cur = project;
        for (int i = 0; i < joinsAfter; i++)
        {
            cur = Join(cur, Table("d" + i, 0, new Int64Type()));
        }
        var plan = new Plan()
        {
            Relations =
            [
                new WriteRelation()
                {
                    Input = cur,
                    NamedObject = new NamedTable() { Names = ["out"] },
                    TableSchema = new NamedStruct() { Names = Enumerable.Range(0, cur.OutputLength).Select(i => "c" + i).ToList() }
                }
            ]
        };
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("cast-null-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .SetLateMaterializationMinimumSaving(minimumSaving)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 400, MinCachePageCount = 400 });
        await using var stream = builder.Build();
        var report = builder.LateMaterializationReport!;
        Assert.Empty(report.Skipped);
        var stores = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Where(x => x.RowStore != null).ToList();
        var candidate = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, project));
        output.WriteLine($"bar {minimumSaving}, joins {joinsAfter}: project saving {candidate?.Saving}, cost {candidate?.Cost}, net {candidate?.Net}, admitted {candidate?.Admitted}; stores {stores.Count}");
        Assert.Empty(stores);
        Assert.False(candidate?.Admitted == true,
            $"CAST(NULL AS VARCHAR) is null on every row, yet saving {candidate?.Saving}, cost {candidate?.Cost}, net {candidate?.Net} was admitted.");
    }

    [Theory]
    [InlineData(1, 20)]
    [InlineData(128, 30)]
    public async Task ACastOfAPaddedColumnAfterAUnionMustNotBeCountedOnEveryRow(int minimumSaving, int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());

        Relation fact = Table("plain_fact", 1, new StringType());
        var exchange = new ExchangeRelation()
        {
            Input = fact,
            PartitionCount = 10,
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            Targets = [new StandardOutputExchangeTarget() { PartitionIds = [0] }]
        };
        var scattered = new StandardOutputExchangeReferenceRelation() { RelationId = 0, TargetId = 0, ReferenceOutputLength = fact.OutputLength };
        var padding = new ProjectRelation()
        {
            Input = Table("helper", 0, new Int64Type()),
            Expressions = [new NullLiteral()],
            Emit = [0, 1]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [scattered, padding] };
        var cast = new ProjectRelation()
        {
            Input = union,
            Expressions = [new CastExpression() { Expression = Field(1), Type = new StringType() }],
            Emit = [0, 2]
        };
        Relation cur = cast;
        for (int i = 0; i < joinsAfter; i++)
        {
            cur = Join(cur, Table("d" + i, 0, new Int64Type()));
        }
        var plan = new Plan()
        {
            Relations =
            [
                exchange,
                new WriteRelation()
                {
                    Input = cur,
                    NamedObject = new NamedTable() { Names = ["out"] },
                    TableSchema = new NamedStruct() { Names = Enumerable.Range(0, cur.OutputLength).Select(i => "c" + i).ToList() }
                }
            ]
        };
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("cast-padded-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .SetLateMaterializationMinimumSaving(minimumSaving)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 400, MinCachePageCount = 400 });
        await using var stream = builder.Build();
        var report = builder.LateMaterializationReport!;
        Assert.Empty(report.Skipped);
        var stores = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Where(x => x.RowStore != null).ToList();
        var candidate = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, cast));
        output.WriteLine($"bar {minimumSaving}, joins {joinsAfter}: cast saving {candidate?.Saving}, cost {candidate?.Cost}, net {candidate?.Net}, admitted {candidate?.Admitted}; stores {stores.Count}");
        Assert.Empty(stores);
        Assert.False(candidate?.Admitted == true,
            $"CAST(padded_col AS VARCHAR) is null on 90% of rows, yet saving {candidate?.Saving}, cost {candidate?.Cost}, net {candidate?.Net} was admitted.");
    }
}
