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
    public void AnUndoneStoreLeavesTheAggregatesOtherStoreGrouped()
    {
        var p = new StoreDataColumnsRelation() { Input = Wide("plain_p", 2, new StringType()) };
        var q = new StoreDataColumnsRelation() { Input = Wide("plain_q", 2, new StringType()) };
        ReferenceRelation Reference(int root) => new() { RelationId = root, ReferenceOutputLength = 3 };
        // k, p.c0, p.c1, q.c0
        var union = new SetRelation()
        {
            Operation = SetOperation.UnionAll,
            Inputs =
            [
                new ProjectRelation() { Input = Reference(0), Expressions = [new NullLiteral()], Emit = [0, 1, 2, 3] },
                new ProjectRelation() { Input = Reference(1), Expressions = [new NullLiteral()], Emit = [0, 3, 3, 1] }
            ]
        };
        // Every column of p, one of q
        var sums = new AggregateRelation()
        {
            Input = union,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(2), Field(3)] }],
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
        var sumRows = new ProjectRelation() { Input = sums, Expressions = [], Emit = [3, 0, 1, 2] };
        var sumOutput = Write(FourJoins(sumRows), 8).Relations[0];
        // Walked after the aggregate, holds q.c1
        var qRows = Write(FourJoins(Reference(1)), 7).Relations[0];
        var plan = new Plan() { Relations = [p, q, sumOutput, qRows] };
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        // q's grouping is undone, p's stays on its reference
        Assert.True(report.GroupKeys.TryGetValue(sums, out var planned), report.ToString());
        Assert.Equal(new[] { 0, 1 }, planned!.OrderBy(x => x).ToArray());
        Assert.Contains(report.MidPlan, x => x.Admitted && ReferenceEquals(x.Relation, p));
    }
}
