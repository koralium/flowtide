using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void ComputedGroupingReadsEveryGroupedColumnOfTheSameStore()
    {
        var place = new StoreDataColumnsRelation() { Input = Wide("plain_input", 2, new StringType()) };
        var input = JoinedTo(JoinedTo(place, "plain_right"), "plain_other");
        var aggregate = new AggregateRelation()
        {
            Input = input,
            Groupings = [new AggregateGrouping()
            {
                GroupingExpressions = [Field(1), Field(2), new ScalarFunction()
                {
                    ExtensionUrn = FunctionsString.Urn,
                    ExtensionName = FunctionsString.Concat,
                    Arguments = [Field(1), new StringLiteral() { Value = "!" }]
                }]
            }],
            Measures = [new AggregateMeasure()
            {
                Measure = new AggregateFunction()
                {
                    ExtensionUrn = FunctionsArithmetic.Urn,
                    ExtensionName = FunctionsArithmetic.Sum,
                    Arguments = [Field(0)]
                }
            }]
        };
        var plan = Write(aggregate, 4);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var stored = Assert.Single(report.MidPlan, x => x.Admitted && ReferenceEquals(x.Relation, place));
        Assert.Equal([1, 2], stored.Positions);

        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys);

        Assert.IsType<FetchRequiredColumnsRelation>(aggregate.Input);
        Assert.False(report.GroupKeys.ContainsKey(aggregate), report.ToString());
    }

    [Fact]
    public void AggregateGroupingEstimateMatchesTheStoreAfterAllBranchesAreVisited()
    {
        var place = new StoreDataColumnsRelation() { Input = Wide("plain_input", 2, new StringType()) };
        ReferenceRelation Reference() => new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 };
        var aggregate = new AggregateRelation()
        {
            Input = Reference(),
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1)] }],
            Measures = [new AggregateMeasure()
            {
                Measure = new AggregateFunction()
                {
                    ExtensionUrn = FunctionsArithmetic.Urn,
                    ExtensionName = FunctionsArithmetic.Sum,
                    Arguments = [Field(0)]
                }
            }]
        };
        var plan = new Plan()
        {
            Relations = [place, Write(aggregate, 2).Relations[0], Write(FourJoins(Reference()), 7).Relations[0]]
        };
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var stored = Assert.Single(report.MidPlan, x => x.Admitted && ReferenceEquals(x.Relation, place));
        Assert.Equal([1, 2], stored.Positions);

        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys);

        // The second branch makes this a partially grouped store.
        Assert.IsType<FetchRequiredColumnsRelation>(aggregate.Input);
        Assert.False(report.GroupKeys.ContainsKey(aggregate), report.ToString());
    }
}
