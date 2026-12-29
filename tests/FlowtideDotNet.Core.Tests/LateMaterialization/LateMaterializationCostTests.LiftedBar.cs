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
    public void ABarCausedByAnotherUndoneGroupingIsLifted()
    {
        (bool A, bool B, bool Stored, long Saving, long Cost) Estimate(bool aFirst)
        {
            // k, c0, c1, c2
            var p = new StoreDataColumnsRelation() { Input = Wide("plain_p", 3, new StringType()) };
            ReferenceRelation Reference(int root, int length) => new() { RelationId = root, ReferenceOutputLength = length };
            AggregateRelation Aggregate(params int[] fields) => new()
            {
                Input = Reference(0, 4),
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
            // a groups c0 and c2, b groups c0 and c1
            var a = Aggregate(1, 3);
            var b = Aggregate(1, 2);
            int aRoot = aFirst ? 1 : 2;
            var bOutput = Write(FourJoins(new ProjectRelation() { Input = b, Expressions = [], Emit = [2, 0, 1] }), 7).Relations[0];
            // a's rows are held by a root walked after b
            var aOutput = Write(FourJoins(new ProjectRelation() { Input = Reference(aRoot, 3), Expressions = [], Emit = [2, 0, 1] }), 7).Relations[0];
            // Holds c2, which b does not group
            var later = Write(FourJoins(new ProjectRelation() { Input = Reference(0, 4), Expressions = [new NumericLiteral() { Value = 1 }], Emit = [4, 3] }), 6).Relations[0];
            var plan = new Plan() { Relations = aFirst ? [p, a, bOutput, aOutput, later] : [p, bOutput, a, aOutput, later] };
            var (report, _, _) = Analyze(plan, sinkKeys: [0]);
            var stored = report.MidPlan.SingleOrDefault(x => x.Admitted && ReferenceEquals(x.Relation, p));
            return (report.GroupKeys.ContainsKey(a), report.GroupKeys.ContainsKey(b), stored != null, stored?.Saving ?? -1, stored?.Cost ?? -1);
        }

        var bFirst = Estimate(false);
        // b's bar does not stop a, whatever the order
        Assert.Equal(bFirst, Estimate(true));
        Assert.True(bFirst.A);
        Assert.False(bFirst.B);
    }
}
