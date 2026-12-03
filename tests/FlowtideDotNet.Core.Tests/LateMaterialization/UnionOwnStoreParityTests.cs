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
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class UnionOwnStoreParityTests
{
    private static ReadRelation Wide(string name, int payload)
    {
        var names = new List<string>() { "k" };
        var types = new List<SubstraitBaseType>() { new Int64Type() };
        for (int i = 0; i < payload; i++)
        {
            names.Add("c" + i);
            types.Add(new StringType());
        }
        return new ReadRelation()
        {
            NamedTable = new NamedTable() { Names = [name] },
            BaseSchema = new NamedStruct() { Names = names, Struct = new Struct() { Types = types } }
        };
    }

    private static (LateMaterializationReport Report, int Stores, Plan Plan) RunAuto(Plan plan, IReadOnlyList<int>? sinkKeys = null)
    {
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var connectors = new ConnectorManager();
        connectors.AddSource(new TestSources());
        connectors.AddSink(new TestSinks(sinkKeys));
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        int stores = LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        return (report, stores, plan);
    }

    private sealed class TestSources : RegexConnectorSourceFactory
    {
        public TestSources() : base("*") { }
        public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, System.Threading.Tasks.Dataflow.DataflowBlockOptions dataflowBlockOptions) => throw new NotSupportedException();
        public override FlowtideDotNet.Core.Lineage.TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema) => new("test", readRelation.NamedTable.DotSeperated, default);
        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation) => readRelation.NamedTable.DotSeperated.StartsWith("plain") ? null : ["k"];
    }

    private sealed class TestSinks : RegexConnectorSinkFactory
    {
        private readonly IReadOnlyList<int>? _keys;
        public TestSinks(IReadOnlyList<int>? keys) : base("*") { _keys = keys; }
        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation) => _keys;
        public override FlowtideDotNet.Base.Vertices.IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, System.Threading.Tasks.Dataflow.ExecutionDataflowBlockOptions dataflowBlockOptions) => throw new NotSupportedException();
        public override FlowtideDotNet.Core.Lineage.TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema) => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    [Fact]
    public void TwoPlacesWithComplementaryNullsPassUnion()
    {
        // Two StoreDataColumnsRelation views, each with nulls in the other's stored columns
        var v1 = new StoreDataColumnsRelation()
        {
            Input = new ProjectRelation()
            {
                Input = Wide("plain_a", 6),
                Expressions = [new NullLiteral()],
                Emit = [0, 1, 2, 3, 4, 5, 6, 7, 7, 7, 7, 7, 7]
            }
        };
        var v2 = new StoreDataColumnsRelation()
        {
            Input = new ProjectRelation()
            {
                Input = Wide("plain_b", 6),
                Expressions = [new NullLiteral()],
                Emit = [0, 7, 7, 7, 7, 7, 7, 1, 2, 3, 4, 5, 6]
            }
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [v1, v2] };
        var plan = Write(union, 13);
        var (report, _, _) = RunAuto(plan, sinkKeys: [0]);
        Assert.True(report.Unions.ContainsKey(union), "Both places' columns should pass the union beside each other's nulls");
        Assert.Equal(12, report.Unions[union].Count);
        Assert.Equal(3, union.OutputLength);
        Assert.DoesNotContain(RowStorePlaces.Walk([union]), relation => relation is FetchRequiredColumnsRelation);
    }

    [Fact]
    public void NestedPlaceReadBehindUnionMatchesAnalysis()
    {
        // A place over two sources, null rows, a filter
        var a = Wide("a", 6);
        var b = Wide("b", 6);
        var join = new MergeJoinRelation()
        {
            Left = a,
            Right = b,
            Type = JoinType.Left,
            LeftKeys = [Field(0)],
            RightKeys = [Field(7)],
            Emit = [0, 1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        var nulls = new ProjectRelation()
        {
            Input = Wide("plain_h", 1),
            Expressions = [new NullLiteral()],
            Emit = [0, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [place, nulls] };
        var filter = new FilterRelation()
        {
            Input = union,
            Condition = Compare(FunctionsComparison.Equal, Field(1), new StringLiteral() { Value = "x" })
        };
        var outer = new MergeJoinRelation()
        {
            Left = filter,
            Right = Wide("plain_d", 1),
            Type = JoinType.Left,
            LeftKeys = [Field(0)],
            RightKeys = [Field(13)]
        };
        var plan = Write(outer, 15);
        var (report, stores, _) = RunAuto(plan, sinkKeys: [0]);
        int admittedHosts = report.Hosts.Count(x => x.Admitted);
        int admittedOwn = report.MidPlan.Count(x => x.Admitted);
        // The rewrite builds the stores the estimate admits
        if (!LateMaterializationPass.OwnStoresOnlyForTests)
        {
            Assert.Equal(admittedHosts + admittedOwn, stores);
        }
    }

    [Fact]
    public void PlaceOverUnnestedHostMatchesPadInUnion()
    {
        // A place over a and plain rows, then two branches
        var a = Wide("a", 6);
        var plain = Wide("plain_v", 6);
        var join = new MergeJoinRelation()
        {
            Left = a,
            Right = plain,
            Type = JoinType.Left,
            LeftKeys = [Field(0)],
            RightKeys = [Field(7)],
            Emit = [0, 1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        // The filter reads a's text: a's reference stays in the row
        var filtered = new FilterRelation()
        {
            Input = place,
            Condition = Compare(FunctionsComparison.Equal, Field(1), new StringLiteral() { Value = "x" })
        };
        // Branch 0: [k, a.c1..a.c5, plain.c0..plain.c5]
        // Branch 1: [k, NULL..NULL, plain.c0..plain.c5] (from same filtered place)
        var b0 = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 13 };
        var b1 = new ProjectRelation()
        {
            Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 13 },
            Expressions = [new NullLiteral()],
            Emit = [0, 1, 13, 13, 13, 13, 13, 7, 8, 9, 10, 11, 12]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [b0, b1] };
        var plan = Write(union, 13);
        plan.Relations.Insert(0, filtered);
        var (report, _, _) = RunAuto(plan, sinkKeys: [0]);
        // a's columns sit behind a's reference, not the place's
        // So a's other texts pass beside the nulls
        Assert.Contains(2, report.Unions[union]);
    }
}
