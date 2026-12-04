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

public class ColumnsLeftJoinedOnAPaddedFilterTests(Xunit.Abstractions.ITestOutputHelper output)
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

    private static Relation Join(Relation left, ReadRelation right, JoinType type = JoinType.Inner, int leftKey = 0)
    {
        return new MergeJoinRelation()
        {
            Left = left,
            Right = right,
            Type = type,
            LeftKeys = [Field(leftKey)],
            RightKeys = [Field(left.OutputLength)]
        };
    }

    // A scattered fact, a padded union, a dimension joined after
    private static (Plan Plan, ReadRelation Dimension) LeftJoinedWithAPaddedCondition(string dimensionName, int joinsAfter, bool inFilter, bool wholeRows = false)
    {
        Relation fact = Table("fact", 10, new StringType());
        for (int i = 0; i < 4; i++)
        {
            fact = Join(fact, Table("p" + i, 0, new Int64Type()));
        }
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
        // Every column but k is null on the helper's rows
        var padding = new ProjectRelation() { Input = Table("helper", 0, new Int64Type()), Expressions = exprs, Emit = emit };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [scattered, padding] };
        var dimension = Table(dimensionName, 1, new StringType());
        // p0's key, null on padded rows, as key or filter
        var join = new MergeJoinRelation()
        {
            Left = union,
            Right = dimension,
            Type = JoinType.Left,
            LeftKeys = [Field(inFilter ? 0 : 11)],
            RightKeys = [Field(union.OutputLength)],
            PostJoinFilter = !inFilter ? null : wholeRows
                // A function without a column form reads whole rows
                ? new ScalarFunction() { ExtensionUrn = "extension:test:rows", ExtensionName = "row_only_equal", Arguments = [Field(11), Field(union.OutputLength)] }
                : Compare(FunctionsComparison.Equal, Field(11), Field(union.OutputLength))
        };
        Relation cur = join;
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
        return (plan, dimension);
    }

    private static string Describe(LateMaterializationReport report, ReadRelation dimension)
    {
        var own = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, dimension));
        var host = report.Hosts.SingleOrDefault(x => ReferenceEquals(x.Host, dimension));
        return $"own {(own == null ? "none" : $"saving {own.Saving}, cost {own.Cost}, net {own.Net}, {(own.Admitted ? "admitted" : "declined")}")}; " +
            $"host {(host == null ? "none" : $"saving {host.Saving}, cost {host.Cost}, net {host.Net}, {(host.Admitted ? "admitted" : "declined")}")}";
    }

    private static bool Admitted(LateMaterializationReport report, ReadRelation dimension)
    {
        return report.MidPlan.Any(x => ReferenceEquals(x.Relation, dimension) && x.Admitted)
            || report.Hosts.Any(x => ReferenceEquals(x.Host, dimension) && x.Admitted);
    }

    [Theory]
    [InlineData("plain_dimension", 60)]
    [InlineData("plain_dimension", 120)]
    [InlineData("dimension", 60)]
    [InlineData("dimension", 120)]
    public void APaddedColumnInALeftJoinsFilterCountsAsAPaddedKeyDoes(string dimensionName, int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var (keyPlan, keyDimension) = LeftJoinedWithAPaddedCondition(dimensionName, joinsAfter, false);
        var keyReport = LateMaterializationPass.Analyze(keyPlan, connectors, functions, 1);
        var (plan, dimension) = LeftJoinedWithAPaddedCondition(dimensionName, joinsAfter, true);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        output.WriteLine($"padded key: {Describe(keyReport, keyDimension)}; padded filter: {Describe(report, dimension)}");
        output.WriteLine(report.ToString());
        Assert.False(Admitted(keyReport, keyDimension));
        // A null meets no comparison, in the keys or the filter
        Assert.False(Admitted(report, dimension), $"A column that is null on the padded rows is stored at the default bar: {Describe(report, dimension)}");
    }

    [Theory]
    [InlineData("plain_dimension", 60)]
    [InlineData("dimension", 60)]
    public void AFilterThatReadsWholeRowsCountsEveryColumnAsAKey(string dimensionName, int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var (plan, dimension) = LeftJoinedWithAPaddedCondition(dimensionName, joinsAfter, true, true);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        output.WriteLine($"whole-row filter: {Describe(report, dimension)}");
        output.WriteLine(report.ToString());
        var own = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, dimension));
        // Counted on the rows that hold it, the store loses
        Assert.True(own.Saving < own.Cost, $"The dimension is credited on the padded rows: {Describe(report, dimension)}");
        Assert.False(Admitted(report, dimension), $"A column that is null on the padded rows is stored at the default bar: {Describe(report, dimension)}");
    }

    [Theory]
    [InlineData("plain_dimension", 60, 1000)]
    [InlineData("dimension", 60, 1000)]
    public async Task AStreamAtTheDefaultBarDoesNotStoreAColumnLeftJoinedWithAPaddedFilter(string dimensionName, int joinsAfter, int cachePages)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var (plan, dimension) = LeftJoinedWithAPaddedCondition(dimensionName, joinsAfter, true);
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("left-padded-filter-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = cachePages, MinCachePageCount = cachePages });
        await using var stream = builder.Build();
        var report = builder.LateMaterializationReport!;
        Assert.Empty(report.Skipped);
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        bool own = RowStorePlaces.Walk(plan.Relations).Any(x => x is StoreDataColumnsRelation store && ReferenceEquals(store.Input, dimension));
        output.WriteLine($"own store placed {own}; source store placed {dimension.RowStore != null}; {Describe(report, dimension)}; {report}");
        Assert.False(own || dimension.RowStore != null, $"Placed a store of a column null on the padded rows: {Describe(report, dimension)}");
    }
}
