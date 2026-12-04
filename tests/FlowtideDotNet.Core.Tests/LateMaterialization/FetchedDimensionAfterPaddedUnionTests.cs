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
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class FetchedDimensionAfterPaddedUnionTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private sealed class KeyedSources : RegexConnectorSourceFactory
    {
        public KeyedSources() : base("*") { }

        public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => throw new NotSupportedException();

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
            => throw new NotSupportedException();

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

    // Scattered keyed fact, padded union, then a plain dimension
    private static (Plan Plan, Relation Dimension) ScatteredUnionThenDimension(int factColumns, int dimensionColumns, int joinsAfter)
    {
        Relation fact = Table("fact", factColumns, new StringType());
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
        var padding = new ProjectRelation() { Input = Table("helper", 0, new Int64Type()), Expressions = exprs, Emit = emit };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [scattered, padding] };
        var dimension = Table("plain_dimension", dimensionColumns, new StringType());
        Relation joined = Join(union, dimension);
        var fetched = new ProjectRelation()
        {
            Input = joined,
            Expressions = Enumerable.Range(1, dimensionColumns).Select(i => (Expression)new ScalarFunction()
            {
                ExtensionUrn = FunctionsComparison.Urn,
                ExtensionName = FunctionsComparison.IsNotDistinctFrom,
                Arguments = [Field(union.OutputLength + i), Field(union.OutputLength + i)]
            }).ToList(),
            Emit = new[] { 0 }.Concat(Enumerable.Range(union.OutputLength + 1, dimensionColumns)).ToList()
        };
        Relation cur = fetched;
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
        return (plan, fetched);
    }

    [Theory]
    [InlineData(10, 3, 60)]
    [InlineData(10, 1, 60)]
    public void FetchingAFullDimensionBelowAPaddedUnionStillCountsEveryRow(int factColumns, int dimensionColumns, int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedSources());
        connectors.AddSink(new Sinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        foreach (var bar in new[] { 1, 40, LateMaterializationPass.DefaultMinimumSaving })
        {
            var (plan, dimension) = ScatteredUnionThenDimension(factColumns, dimensionColumns, joinsAfter);
            var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: bar);
            var store = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, dimension));
            output.WriteLine($"bar {bar}: dimension {(store == null ? "no candidate" : $"saving {store.Saving}, cost {store.Cost}, net {store.Net}, {(store.Admitted ? "admitted" : "declined")}")}; {report}");
        }
        var (atDefault, dim) = ScatteredUnionThenDimension(factColumns, dimensionColumns, joinsAfter);
        var decided = LateMaterializationPass.Analyze(atDefault, connectors, functions, 1);
        var candidate = decided.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, dim));
        // Padded rows join the dimension too
        long everyRow = 32L * dimensionColumns * joinsAfter;
        Assert.True(candidate != null && candidate.Admitted,
            $"The dimension's columns are in every row after the union ({everyRow} bytes of copies), yet the estimate saves {candidate?.Saving}, costs {candidate?.Cost}, net {candidate?.Net}; {decided}");
    }
}
