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
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class DeclinedOnALaterLookTests
{
    private sealed class AuditSources : RegexConnectorSourceFactory
    {
        public AuditSources() : base("*") { }

        public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => throw new NotSupportedException();

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation)
            => readRelation.NamedTable.DotSeperated.StartsWith("plain") ? null : ["k"];
    }

    private sealed class AuditSinks : RegexConnectorSinkFactory
    {
        public AuditSinks() : base("*") { }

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

    private static Relation Join(Relation left, string rightName)
    {
        return new MergeJoinRelation()
        {
            Left = left,
            Right = Table(rightName, 0, new Int64Type()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(left.OutputLength)]
        };
    }

    private static (ConnectorManager connectors, FunctionsRegister functions) Context()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new AuditSources());
        connectors.AddSink(new AuditSinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        return (connectors, functions);
    }

    // Admitted alone, declined once its union passes it
    [Fact]
    public void AStoreDeclinedOnALaterLookLeavesNoColumnInItsUnion()
    {
        var (connectors, functions) = Context();
        var src = Table("plain_src", 1, new StringType());
        // Four joins: saves 128, costs 120, net 8
        var j1 = Join(Join(Join(Join(src, "d1"), "d2"), "d3"), "d4");
        var j2 = Join(Join(Join(Join(Table("other", 0, new Int64Type()), "e1"), "e2"), "e3"), "e4");
        var pad = new ProjectRelation()
        {
            Input = j2,
            Expressions = [new NullLiteral()],
            Emit = [0, 5, 1, 2, 3, 4]
        };
        var union = new SetRelation()
        {
            Operation = SetOperation.UnionAll,
            Inputs = [j1, pad]
        };
        var plan = new Plan()
        {
            Relations =
            [
                union,
                new WriteRelation()
                {
                    Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = union.OutputLength },
                    NamedObject = new NamedTable() { Names = ["out1"] },
                    TableSchema = new NamedStruct() { Names = Enumerable.Range(0, union.OutputLength).Select(i => "c" + i).ToList() }
                },
                new WriteRelation()
                {
                    Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = union.OutputLength },
                    NamedObject = new NamedTable() { Names = ["out2"] },
                    TableSchema = new NamedStruct() { Names = Enumerable.Range(0, union.OutputLength).Select(i => "c" + i).ToList() }
                }
            ]
        };

        var r = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: 8);
        var own = r.OwnStores();
        Assert.False(own.ContainsKey(src), "Expected src to be declined on Look 1 when 2nd reader drops Net below 8");
        Assert.True(!r.Unions.TryGetValue(union, out var cols) || cols is null || cols.Count == 0,
            $"src is NOT in OwnStores(), yet report.Unions[union] still contains columns [{string.Join(",", cols ?? [])}]!");
    }
}
