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
    public void LiftingABarDoesNotTakeAnotherAggregatesGrouping()
    {
        // k, c0, c1, c2, c3
        var p = new StoreDataColumnsRelation() { Input = Wide("plain_p", 4, new StringType()) };
        ReferenceRelation Reference(int root, int length) => new() { RelationId = root, ReferenceOutputLength = length };
        AggregateRelation Aggregate(params int[] fields) => new()
        {
            Input = Reference(0, 5),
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
        Relation Out(Relation input, List<int> emit) => Write(FourJoins(new ProjectRelation() { Input = input, Expressions = [], Emit = emit }), emit.Count + 4).Relations[0];
        // i groups c0, c1 and holds c0 on
        var i = Aggregate(1, 2);
        // j groups c1, c2 and holds both on
        var j = Aggregate(2, 3);
        // k groups c0, c3 and holds c3 on
        var k = Aggregate(1, 4);
        // Holds c1, which k does not group
        var later = Write(FourJoins(new ProjectRelation() { Input = Reference(0, 5), Expressions = [new NumericLiteral() { Value = 1 }], Emit = [5, 2] }), 6).Relations[0];
        var plan = new Plan() { Relations = [p, Out(i, [2, 0]), Out(j, [2, 0, 1]), Out(k, [2, 1]), later] };
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        var stored = report.MidPlan.SingleOrDefault(x => x.Admitted && ReferenceEquals(x.Relation, p));
        var decided = (report.GroupKeys.ContainsKey(i), report.GroupKeys.ContainsKey(j), report.GroupKeys.ContainsKey(k), stored?.Saving ?? -1, stored?.Cost ?? -1);
        // j's grouping is not traded for i's
        Assert.True(!decided.Item1 && decided.Item2 && !decided.Item3, decided.ToString());
    }
}
