using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void APlaceBundlesTwoReferencesToTheSameNumberedSource()
    {
        var source = Wide("fact", 2, new StringType());
        var join = new MergeJoinRelation()
        {
            Left = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 },
            Right = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 },
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        var plan = Write(place, 6);
        plan.Relations.Insert(0, source);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0, 3]);

        Assert.True(Of(report, "fact").Admitted);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        var fetch = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[1]).Input);
        var store = Assert.IsType<StoreDataColumnsRelation>(fetch.Input);
        Assert.Equal([1, 3], store.RowStore!.StoredColumns);
    }

    [Fact]
    public void APlaceCanBundleAnOutputConsistingOnlyOfReferences()
    {
        var join = new MergeJoinRelation()
        {
            Left = Wide("a", 2, new StringType()),
            Right = Wide("b", 2, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)],
            Emit = [1, 2, 4, 5]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        var project = new ProjectRelation()
        {
            Input = place,
            Expressions = [new NumericLiteral() { Value = 1 }],
            Emit = [4, 0, 1, 2, 3]
        };
        var plan = Write(project, 5);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        Assert.Contains(report.MidPlan, x => ReferenceEquals(x.Relation, place) && x.Admitted);
        Assert.True(Of(report, "a").Admitted);
        Assert.True(Of(report, "b").Admitted);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        Assert.True(RowStoreHostCollector.Collect(plan.Relations).Values.OfType<StoreDataColumnsRelation>().Any());
    }
}
