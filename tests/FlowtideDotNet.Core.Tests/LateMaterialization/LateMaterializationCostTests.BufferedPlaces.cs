using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void ABufferedViewMarkedForARowStoreStillGetsAStore()
    {
        // SQL puts the place behind the buffer
        var buffer = new BufferRelation() { Input = Wide("lookup", 2, new StringType()) };
        var place = new StoreDataColumnsRelation() { Input = buffer };
        var plan = Write(JoinedTo(place, "dimension"), 4);
        var (report, connectors, functions) = Analyze(plan);

        Assert.Contains(report.MidPlan, candidate => candidate.Admitted);
        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions));
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var join = Assert.IsType<MergeJoinRelation>(Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input).Input);
        Assert.Same(buffer, Assert.IsType<StoreDataColumnsRelation>(join.Left).Input);
    }
}
