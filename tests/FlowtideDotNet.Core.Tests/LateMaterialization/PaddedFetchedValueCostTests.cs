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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class PaddedFetchedValueCostTests(Xunit.Abstractions.ITestOutputHelper output)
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

    [Theory]
    [InlineData(1, false)]
    [InlineData(128, false)]
    [InlineData(1, true)]
    [InlineData(128, true)]
    public async Task FetchingAPaddedStringDoesNotMakeEveryRowWide(int minimumSaving, bool buildStream)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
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
        var padding = new ProjectRelation()
        {
            Input = Table("helper", 0, new Int64Type()),
            Expressions = Enumerable.Range(1, fact.OutputLength - 1).Select(_ => (Expression)new NullLiteral()).ToList(),
            Emit = Enumerable.Range(0, fact.OutputLength).ToList()
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [scattered, padding] };
        var fetched = new FilterRelation()
        {
            Input = union,
            Condition = new ScalarFunction()
            {
                ExtensionUrn = FunctionsComparison.Urn,
                ExtensionName = FunctionsComparison.IsNotDistinctFrom,
                Arguments = [Field(1), Field(1)]
            },
            Emit = [0, 1]
        };
        Relation cur = fetched;
        for (int i = 0; i < 10; i++)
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
        LateMaterializationReport report;
        if (buildStream)
        {
            var builder = new FlowtideBuilder("padded-fetched-cost-" + Guid.NewGuid().ToString("N"))
                .AddPlan(plan, false)
                .AddConnectorManager(connectors)
                .SetLateMaterializationMinimumSaving(minimumSaving)
                .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 240, MinCachePageCount = 240 });
            await using var stream = builder.Build();
            report = builder.LateMaterializationReport!;
        }
        else
        {
            report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: minimumSaving);
            Assert.Contains(1, report.Unions[union]);
        }
        Assert.Empty(report.Skipped);
        var candidate = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, fetched));
        if (candidate?.Admitted == true)
        {
            if (!buildStream)
            {
                LateMaterializationPass.Place(plan, report);
                LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
                RowStorePlaces.Remove(plan.Relations);
            }
            RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
            Assert.Contains(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>(),
                store => ReferenceEquals(store.Input, fetched) && store.RowStore!.StoredColumns.Count == 1);
        }
        output.WriteLine($"build {buildStream}, bar {minimumSaving}: fetched saving {candidate?.Saving}, cost {candidate?.Cost}, net {candidate?.Net}; {report}");
        // Fetching preserves the nulls on padded rows
        Assert.False(candidate?.Admitted == true,
            $"Fetched strings remain padded: 0.1 * 32 + 0.9 * 4 = 6.8 bytes per row is below the 8-byte reference, yet saving {candidate?.Saving}, cost {candidate?.Cost}, net {candidate?.Net} was admitted.");
    }
}
