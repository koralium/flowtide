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
    public void AnUndoneGroupingDoesNotBarAnUnrelatedStoreForGood()
    {
        (bool First, bool Second, bool Stored, long Saving, long Cost) Estimate(bool firstAggregateFirst)
        {
            var p = new StoreDataColumnsRelation() { Input = Wide("plain_p", 2, new StringType()) };
            var q = new StoreDataColumnsRelation() { Input = Wide("plain_q", 2, new StringType()) };
            ReferenceRelation Reference(int root) => new() { RelationId = root, ReferenceOutputLength = 3 };
            AggregateRelation Aggregate(Relation input, params int[] fields) => new()
            {
                Input = input,
                Groupings = [new AggregateGrouping() { GroupingExpressions = fields.Select(x => (Expression)Field(x)).ToList() }],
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
            var first = Aggregate(Reference(0), 1);
            var firstRows = new ProjectRelation() { Input = first, Expressions = [], Emit = [1, 0] };
            var firstOutput = Write(FourJoins(firstRows), 6).Relations[0];
            var union = new SetRelation()
            {
                Operation = SetOperation.UnionAll,
                Inputs =
                [
                    new ProjectRelation() { Input = Reference(0), Expressions = [new NullLiteral()], Emit = [0, 1, 2, 3] },
                    new ProjectRelation() { Input = Reference(1), Expressions = [new NullLiteral()], Emit = [0, 3, 3, 1] }
                ]
            };
            var second = Aggregate(union, 1, 2, 3);
            var secondRows = new ProjectRelation() { Input = second, Expressions = [], Emit = [3, 0, 1, 2] };
            var secondOutput = Write(FourJoins(secondRows), 8).Relations[0];
            var qRows = Write(FourJoins(Reference(1)), 7).Relations[0];
            var plan = new Plan() { Relations = firstAggregateFirst ? [p, q, firstOutput, secondOutput, qRows] : [p, q, secondOutput, firstOutput, qRows] };
            var (report, _, _) = Analyze(plan, sinkKeys: [0]);
            var stored = report.MidPlan.SingleOrDefault(x => x.Admitted && ReferenceEquals(x.Relation, p));
            // The order of the roots decides nothing
            return (report.GroupKeys.ContainsKey(first), report.GroupKeys.ContainsKey(second), stored != null, stored?.Saving ?? -1, stored?.Cost ?? -1);
        }

        var either = Estimate(false);
        Assert.Equal(either, Estimate(true));
        // One of the two groups on p, either order
        Assert.True(either.First || either.Second);
        Assert.True(either.Stored);
    }
}
