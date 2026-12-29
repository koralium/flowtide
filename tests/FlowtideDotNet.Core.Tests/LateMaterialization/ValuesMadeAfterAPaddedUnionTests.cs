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

public class ValuesMadeAfterAPaddedUnionTests(Xunit.Abstractions.ITestOutputHelper output)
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

    // The relation after the union gives out k and one string
    private static Relation After(string kind, Relation union)
    {
        return kind switch
        {
            "upper" => new ProjectRelation()
            {
                Input = union,
                Expressions = [new ScalarFunction() { ExtensionUrn = FunctionsString.Urn, ExtensionName = FunctionsString.Upper, Arguments = [Field(1)] }],
                Emit = [0, 2]
            },
            "window" => new ConsistentPartitionWindowRelation()
            {
                Input = union,
                PartitionBy = [Field(0)],
                OrderBy = [new SortField() { Expression = Field(0), SortDirection = SortDirection.SortDirectionAscNullsFirst }],
                WindowFunctions = [new WindowFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.RowNumber, Arguments = [] }],
                Emit = [0, 1]
            },
            _ => throw new ArgumentException(kind)
        };
    }

    // Scattered string, null padding, then a relation remaking it
    private static (Plan Plan, SetRelation Union, Relation Made) PaddedThenMade(string kind, int joinsAfter, bool keyed)
    {
        Relation fact = Table(keyed ? "fact" : "plain_fact", 1, new StringType());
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
        var made = After(kind, union);
        Relation cur = made;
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
        return (plan, union, made);
    }

    private static string Describe(MidPlanCandidate? store)
    {
        return store == null ? "no candidate" : $"columns {store.Columns}, saving {store.Saving}, cost {store.Cost}, net {store.Net}, {(store.Admitted ? "admitted" : "declined")}";
    }

    [Theory]
    [InlineData("upper", 60, false)]
    [InlineData("upper", 60, true)]
    [InlineData("window", 60, false)]
    [InlineData("window", 60, true)]
    public void AValueMadeAfterAPaddedUnionIsCountedOnlyOnTheRowsThatHaveIt(string kind, int joinsAfter, bool keyed)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var (plan, union, made) = PaddedThenMade(kind, joinsAfter, keyed);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        var store = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, made));
        var unionStore = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, union));
        output.WriteLine($"{kind}, joins {joinsAfter}, keyed {keyed}: the made value's store: {Describe(store)}; the union's: {Describe(unionStore)}; {report}");
        // The string is null on nine rows of ten
        Assert.False(store?.Admitted == true, $"A store of a {kind} value that is null on the padded rows is admitted: saving {store?.Saving}, cost {store?.Cost}, net {store?.Net}");
    }

    [Theory]
    [InlineData("upper", 60, 240, false)]
    [InlineData("upper", 60, 240, true)]
    [InlineData("window", 60, 240, false)]
    [InlineData("window", 60, 240, true)]
    public async Task AStreamAtTheDefaultBarDoesNotStoreAValueMadeAfterAPaddedUnion(string kind, int joinsAfter, int cachePages, bool keyed)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var (plan, union, made) = PaddedThenMade(kind, joinsAfter, keyed);
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("padded-made-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = cachePages, MinCachePageCount = cachePages });
        await using var stream = builder.Build();
        var report = builder.LateMaterializationReport!;
        bool placed = RowStorePlaces.Walk(plan.Relations).Any(x => x is StoreDataColumnsRelation store && store.RowStore != null && ReferenceEquals(store.Input, made));
        output.WriteLine($"{kind}, keyed {keyed}: union carries {(report.Unions.TryGetValue(union, out var carried) ? string.Join(",", carried) : "nothing")}; store placed {placed}; proposed at {string.Join(",", report.ProposedAt)}; {report}");
        Assert.Empty(report.Skipped);
        Assert.DoesNotContain(report.MidPlan, x => ReferenceEquals(x.Relation, made) && x.Admitted);
        Assert.False(placed);
    }
}
