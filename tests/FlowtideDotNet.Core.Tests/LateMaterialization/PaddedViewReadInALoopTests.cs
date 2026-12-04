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
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class PaddedViewReadInALoopTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private sealed class Sources : RegexConnectorSourceFactory
    {
        public Sources() : base("*") { }

        public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSource(readRelation, new DifferentialTable(readRelation.NamedTable.DotSeperated, readRelation.BaseSchema.Names.Count), functionsRegister);

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation) => null;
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

    private static WriteRelation Sink(string name, Relation input)
    {
        return new WriteRelation()
        {
            Input = input,
            NamedObject = new NamedTable() { Names = [name] },
            TableSchema = new NamedStruct() { Names = Enumerable.Range(0, input.OutputLength).Select(i => "c" + i).ToList() }
        };
    }

    // A padded view read by a loop, numbered either side
    private static (Plan Plan, SetRelation Union) PaddedViewReadInALoop(bool viewFirst, int joinsAfter)
    {
        var fact = Table("plain_fact", 1, new StringType());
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
        Relation view = union;
        for (int i = 0; i < joinsAfter; i++)
        {
            view = Join(view, Table("d" + i, 0, new Int64Type()));
        }
        int viewId = viewFirst ? 1 : 3;
        ReferenceRelation Reference() => new() { RelationId = viewId, ReferenceOutputLength = view.OutputLength };
        var loop = new IterationRelation()
        {
            IterationName = "it",
            LoopPlan = new SetRelation()
            {
                Operation = SetOperation.UnionAll,
                Inputs = [Reference(), new IterationReferenceReadRelation() { IterationName = "it", ReferenceOutputLength = view.OutputLength }]
            }
        };
        // A join after the loop asks what the loop's columns hold
        var looped = Sink("looped", Join(loop, Table("after", 0, new Int64Type())));
        var sink = Sink("out", Reference());
        var plan = new Plan() { Relations = viewFirst ? [exchange, view, looped, sink] : [exchange, looped, sink, view] };
        return (plan, union);
    }

    private static string Describe(MidPlanCandidate? store)
    {
        return store == null ? "no candidate" : $"saving {store.Saving}, cost {store.Cost}, net {store.Net}, {(store.Admitted ? "admitted" : "declined")}";
    }

    [Theory]
    [InlineData(10)]
    [InlineData(60)]
    public void APaddedViewNumberedAfterTheLoopThatReadsItIsEstimatedTheSame(int joinsAfter)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var (firstPlan, firstUnion) = PaddedViewReadInALoop(true, joinsAfter);
        var (lastPlan, lastUnion) = PaddedViewReadInALoop(false, joinsAfter);
        var first = LateMaterializationPass.Analyze(firstPlan, connectors, functions, 1);
        var last = LateMaterializationPass.Analyze(lastPlan, connectors, functions, 1);
        var before = first.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, firstUnion));
        var after = last.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, lastUnion));
        output.WriteLine($"view first: {Describe(before)}; view after the loop: {Describe(after)}");
        output.WriteLine(first.ToString());
        output.WriteLine(last.ToString());
        Assert.Equal(before?.Saving, after?.Saving);
        Assert.Equal(before?.Admitted, after?.Admitted);
        Assert.False(after?.Admitted == true, $"A padded string is stored when its view is numbered after the loop: {Describe(after)}");
    }
}
