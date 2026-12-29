using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void RecheckingGroupingEligibilityAlsoCorrectsItsCost()
    {
        (long Saving, long Cost) Estimate(bool aggregateFirst)
        {
            var place = new StoreDataColumnsRelation() { Input = Wide("plain_input", 2, new StringType()) };
            ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 3 };
            var aggregate = new AggregateRelation()
            {
                Input = Reference(),
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1)] }],
                Measures = [new AggregateMeasure()
                {
                    Measure = new FlowtideDotNet.Substrait.Expressions.AggregateFunction()
                    {
                        ExtensionUrn = FunctionsArithmetic.Urn,
                        ExtensionName = FunctionsArithmetic.Sum,
                        Arguments = [Field(0)]
                    }
                }]
            };
            var groupedRows = new ProjectRelation() { Input = aggregate, Expressions = [], Emit = [1, 0] };
            var sums = Write(FourJoins(groupedRows), 6).Relations[0];
            var rows = Write(FourJoins(Reference()), 7).Relations[0];
            var plan = new Plan() { Relations = aggregateFirst ? [place, sums, rows] : [place, rows, sums] };
            var (report, _, _) = Analyze(plan, sinkKeys: [0]);
            var stored = Assert.Single(report.MidPlan, x => x.Admitted && ReferenceEquals(x.Relation, place));
            Assert.Equal([1, 2], stored.Positions);
            Assert.False(report.GroupKeys.ContainsKey(aggregate));
            return (stored.Saving, stored.Cost);
        }

        Assert.Equal(Estimate(false), Estimate(true));
    }
}
