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

public class ComputedPaddingTests(Xunit.Abstractions.ITestOutputHelper output)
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
    [InlineData(1, 10)]
    [InlineData(128, 10)]
    [InlineData(1, 30)]
    [InlineData(128, 30)]
    public async Task ACastOfAPaddedStringStillHasNullPadding(int minimumSaving, int joinsAfter)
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
        var builder = new FlowtideBuilder("plain-padded-cost-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .SetLateMaterializationMinimumSaving(minimumSaving)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 240, MinCachePageCount = 240 });
        await using var stream = builder.Build();
        var report = builder.LateMaterializationReport!;
        Assert.Empty(report.Skipped);
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var stores = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Where(x => x.RowStore != null).ToList();
        foreach (var store in stores)
        {
            output.WriteLine($"store input {store.Input.GetType().Name}; is cast {ReferenceEquals(store.Input, cast)}; columns {string.Join(",", store.RowStore!.StoredColumns)}");
        }
        var candidate = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, cast));
        output.WriteLine($"bar {minimumSaving}, joins {joinsAfter}: cast saving {candidate?.Saving}, cost {candidate?.Cost}, net {candidate?.Net}; {report}");
        if (candidate?.Admitted == true)
        {
            Assert.Equal(new[] { 1 }, candidate.Positions);
            Assert.Contains(stores, store => ReferenceEquals(store.Input, cast) && store.RowStore!.StoredColumns.SequenceEqual(new[] { 1 }));
        }
        Assert.Empty(stores);
        // One padded string is narrower than its reference
        Assert.False(candidate?.Admitted == true,
            $"A padded plain string averages at most 0.1 * 36 + 0.9 * 4 = 7.2 bytes, below an 8-byte reference, yet saving {candidate?.Saving}, cost {candidate?.Cost}, net {candidate?.Net} was admitted.");
    }
}
