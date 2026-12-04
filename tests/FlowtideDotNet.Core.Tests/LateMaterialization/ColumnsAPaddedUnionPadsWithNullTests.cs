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
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class ColumnsAPaddedUnionPadsWithNullTests(Xunit.Abstractions.ITestOutputHelper output)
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
            RightKeys = [Field(left.OutputLength)]
        };
    }

    // Scattered fact with a plain string, then null padding
    private static (Plan Plan, SetRelation Union) ScatteredFactWithAPlainColumnPadded(int factColumns, int joinsAfter)
    {
        Relation fact = Join(Table("fact", factColumns, new StringType()), Table("plain_extra", 1, new StringType()));
        // Keep the plain string, drop its key
        var kept = Enumerable.Range(0, factColumns + 1).Append(factColumns + 2).ToList();
        fact = new ProjectRelation() { Input = fact, Expressions = [], Emit = kept };
        var exchange = new ExchangeRelation()
        {
            Input = fact,
            PartitionCount = 10,
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            Targets = [new StandardOutputExchangeTarget() { PartitionIds = [0] }]
        };
        var scattered = new StandardOutputExchangeReferenceRelation() { RelationId = 0, TargetId = 0, ReferenceOutputLength = fact.OutputLength };
        var exprs = new List<Expression>();
        var emit = new List<int>() { 0 };
        for (int i = 1; i < fact.OutputLength; i++)
        {
            exprs.Add(new NullLiteral());
            emit.Add(i);
        }
        var padding = new ProjectRelation() { Input = Table("helper", 0, new Int64Type()), Expressions = exprs, Emit = emit };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [scattered, padding] };
        Relation cur = union;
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
        return (plan, union);
    }

    [Theory]
    [InlineData(1, 60)]
    [InlineData(1, 120)]
    [InlineData(10, 120)]
    public void AColumnPaddedWithNullIsCountedOnlyOnTheRowsThatHaveIt(int factColumns, int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var (plan, union) = ScatteredFactWithAPlainColumnPadded(factColumns, joinsAfter);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        var store = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, union));
        output.WriteLine($"the union's own store: {(store == null ? "no candidate" : $"columns {store.Columns}, saving {store.Saving}, cost {store.Cost}, net {store.Net}, {(store.Admitted ? "admitted" : "declined")}")}; {report}");
        // The plain string is null on padded rows
        Assert.False(store?.Admitted == true, $"A store of a column that is null on the padded rows is admitted: saving {store?.Saving}, cost {store?.Cost}");
    }

    [Theory]
    [InlineData(1, 60)]
    [InlineData(1, 120)]
    public async Task AStreamAtTheDefaultBarDoesNotStoreAColumnPaddedWithNull(int factColumns, int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var (plan, union) = ScatteredFactWithAPlainColumnPadded(factColumns, joinsAfter);
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        // Too small for the places: the plain analysis decides
        var builder = new FlowtideBuilder("padded-null-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 140, MinCachePageCount = 140 });
        await using var stream = builder.Build();
        var report = builder.LateMaterializationReport!;
        bool placed = RowStorePlaces.Walk(plan.Relations).Any(x => x is StoreDataColumnsRelation store && ReferenceEquals(store.Input, union));
        output.WriteLine($"union store placed {placed}; proposed at {string.Join(",", report.ProposedAt)}; {report}");
        Assert.DoesNotContain(report.MidPlan, x => ReferenceEquals(x.Relation, union) && x.Admitted);
        Assert.False(placed);
    }

    // Scattered fact, null padding, a projection reads its string
    private static (Plan Plan, Relation Reader) ScatteredFactReadAfterTheUnion(int joinsAfter)
    {
        Relation fact = Table("fact", 1, new StringType());
        var exchange = new ExchangeRelation()
        {
            Input = fact,
            PartitionCount = 10,
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            Targets = [new StandardOutputExchangeTarget() { PartitionIds = [0] }]
        };
        var scattered = new StandardOutputExchangeReferenceRelation() { RelationId = 0, TargetId = 0, ReferenceOutputLength = fact.OutputLength };
        var padding = new ProjectRelation() { Input = Table("helper", 0, new Int64Type()), Expressions = [new NullLiteral()], Emit = [0, 1] };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [scattered, padding] };
        // Reads the stored string and gives out only its input
        Relation reader = new ProjectRelation()
        {
            Input = union,
            Expressions = [Compare(FunctionsComparison.GreaterThan, Field(1), new StringLiteral() { Value = "m" })],
            Emit = [0, 1]
        };
        Relation cur = reader;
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
        return (plan, reader);
    }

    [Theory]
    [InlineData(60)]
    [InlineData(120)]
    public void ACarriedColumnReadAfterTheUnionIsCountedOnlyOnTheRowsThatHaveIt(int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var (plan, reader) = ScatteredFactReadAfterTheUnion(joinsAfter);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        var store = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, reader));
        output.WriteLine($"the reader's own store: {(store == null ? "no candidate" : $"columns {store.Columns}, saving {store.Saving}, cost {store.Cost}, net {store.Net}, {(store.Admitted ? "admitted" : "declined")}")}; {report}");
        // The string read back is null on the padded rows
        Assert.False(store?.Admitted == true, $"A store of a read copy that is null on the padded rows is admitted: saving {store?.Saving}, cost {store?.Cost}");
    }

    [Theory]
    [InlineData(60, 140)]
    [InlineData(120, 1000)]
    public async Task AStreamAtTheDefaultBarDoesNotStoreACarriedColumnReadAfterTheUnion(int joinsAfter, int cachePages)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var (plan, reader) = ScatteredFactReadAfterTheUnion(joinsAfter);
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("padded-read-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = cachePages, MinCachePageCount = cachePages });
        await using var stream = builder.Build();
        var report = builder.LateMaterializationReport!;
        bool placed = RowStorePlaces.Walk(plan.Relations).Any(x => x is StoreDataColumnsRelation store && ReferenceEquals(store.Input, reader));
        output.WriteLine($"reader store placed {placed}; proposed at {string.Join(",", report.ProposedAt)}; {report}");
        Assert.DoesNotContain(report.MidPlan, x => ReferenceEquals(x.Relation, reader) && x.Admitted);
        Assert.False(placed);
    }
}
