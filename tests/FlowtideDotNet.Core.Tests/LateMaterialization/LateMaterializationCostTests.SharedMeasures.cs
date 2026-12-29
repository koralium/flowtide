using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void SharedMeasuresAreRemappedOnce()
    {
        var place = new StoreDataColumnsRelation()
        {
            Input = Wide("plain_input", 3, new Int64Type())
        };
        var joined = new MergeJoinRelation()
        {
            Left = place,
            Right = Wide("plain_right", 1, new Int64Type()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(4)]
        };
        var measure = new AggregateMeasure()
        {
            Measure = new AggregateFunction()
            {
                ExtensionUrn = FunctionsArithmetic.Urn,
                ExtensionName = FunctionsArithmetic.Sum,
                Arguments = [Field(5)]
            }
        };
        var aggregate = new AggregateRelation()
        {
            Input = joined,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(2), Field(3)] }],
            Measures = [measure, measure]
        };
        var plan = Write(aggregate, 5);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        Assert.Single(report.GroupKeys);
        var selected = Assert.Single(report.MidPlan, x => x.Admitted && ReferenceEquals(x.Relation, place));
        Assert.Equal([2, 3], selected.Positions);

        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys);

        foreach (var item in aggregate.Measures)
        {
            var field = Assert.IsType<StructReferenceSegment>(Assert.IsType<DirectFieldReference>(Assert.Single(item.Measure.Arguments)).ReferenceSegment);
            Assert.Equal(4, field.Field);
        }
        RowReferencePlanValidator.Validate(plan.Relations, functions);
    }
}
