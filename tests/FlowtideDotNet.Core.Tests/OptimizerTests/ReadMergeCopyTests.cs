using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Optimizer.ReadMerge;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.OptimizerTests;

public class ReadMergeCopyTests
{
    private sealed class MutatingSource(bool answer, Action<ReadRelation, IReadOnlyList<ReadRelation>> mutate)
        : RegexConnectorSourceFactory("*")
    {
        public bool Asked { get; private set; }

        public override bool CanShareRead(ReadRelation shared, IReadOnlyList<ReadRelation> places)
        {
            Asked = true;
            mutate(shared, places);
            return answer;
        }

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => throw new NotSupportedException();

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => throw new NotSupportedException();
    }

    private static ReadRelation Read() => new()
    {
        NamedTable = new NamedTable { Names = ["t"] },
        BaseSchema = new NamedStruct
        {
            Names = ["amount"],
            Struct = new Struct { Types = [new DecimalType { Precision = 12, Scale = 2 }] }
        },
        Emit = [0]
    };

    private static Plan Optimize(bool answer, Action<ReadRelation, IReadOnlyList<ReadRelation>> mutate, out ReadRelation first)
    {
        first = Read();
        var source = new MutatingSource(answer, mutate);
        var connectors = new ConnectorManager();
        connectors.AddSource(source);
        var plan = new Plan
        {
            Relations = [new SetRelation { Operation = SetOperation.UnionAll, Inputs = [first, Read()] }]
        };
        ReadMergeOptimizer.Optimize(plan, connectors);
        Assert.True(source.Asked);
        Assert.Equal(answer ? 2 : 1, plan.Relations.Count);
        return plan;
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void SharingDecisionCannotChangePlanEmits(bool answer, bool mutateShared)
    {
        var plan = Optimize(answer, (shared, places) =>
        {
            var read = mutateShared ? shared : places[0];
            read.Emit!.Clear();
        }, out var first);

        Assert.Equal(new[] { 0 }, first.Emit);
        if (answer)
        {
            Assert.Equal(new[] { 0 }, Assert.IsType<ReadRelation>(plan.Relations[1]).Emit);
        }
    }

}
