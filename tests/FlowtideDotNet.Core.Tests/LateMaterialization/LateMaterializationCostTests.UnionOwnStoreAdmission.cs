// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
    public void ASharedComputedStorePassesBothInputsOfAUnion()
    {
        var computed = ComputedFact();
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 9 };
        FilterRelation Branch(string comparison, int value) => new()
        {
            Input = Reference(),
            Condition = Compare(comparison, Field(0), new NumericLiteral() { Value = value })
        };
        var union = Union(Branch(FunctionsComparison.GreaterThan, 0), Branch(FunctionsComparison.LessThan, 10));
        var plan = new Plan()
        {
            Relations = [computed, Write(FourJoins(Reference()), 13).Relations[0], Write(union, 9).Relations[0]]
        };
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var own = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, computed));
        Assert.True(own.Admitted);
        Assert.True(report.Unions.TryGetValue(union, out var carried));
        foreach (int column in Enumerable.Range(1, 8))
        {
            Assert.Contains(column, carried!);
        }

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.False(FetchedBefore(union));
        Assert.Equal(2, union.OutputLength);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AStoreAdmittedOnTheSecondLookPassesItsLaterUnion(bool useEstimatedUnions)
    {
        var (plan, filter, secondUnion) = TwoOwnStoreUnions();
        var (report, connectors, functions) = Analyze(plan);
        var own = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, filter));
        Assert.True(own.Admitted, report.ToString());

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), useEstimatedUnions ? report.Unions : null);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.Contains(RowStorePlaces.Walk(plan.Relations), x => x is StoreDataColumnsRelation store && ReferenceEquals(store.Input, filter));
        Assert.False(FetchedBefore(secondUnion), $"The filter's admitted store has net {own.Net}; the union was allowed columns [{string.Join(",", report.Unions.GetValueOrDefault(secondUnion) ?? [])}].");
    }

    [Fact]
    public void ADecidedStorePassesItsLaterUnion()
    {
        var (plan, _, secondUnion) = TwoOwnStoreUnions();
        var (_, connectors, functions) = Analyze(plan);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1);
        LateMaterializationPass.Place(plan, report);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.Contains(RowStorePlaces.Walk(plan.Relations), x => x is StoreDataColumnsRelation { RowStore: not null });
        Assert.False(FetchedBefore(secondUnion), report.ToString());
    }

    private static (Plan Plan, FilterRelation Filter, SetRelation SecondUnion) TwoOwnStoreUnions()
    {
        var source = Wide("plain_payload", 16, new StringType());
        var firstJoin = new MergeJoinRelation()
        {
            Left = source,
            Right = Wide("a1", 1, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(source.OutputLength)]
        };
        var firstInput = JoinedTo(JoinedTo(firstJoin, "a2"), "a3");
        var firstUnion = Union(firstInput, Padding("helper_a", firstInput.OutputLength - 1));
        Expression? condition = null;
        for (int i = 1; i <= 16; i++)
        {
            var read = Compare(FunctionsComparison.Equal, Field(i), Field(i));
            condition = condition == null ? read : new ScalarFunction()
            {
                ExtensionUrn = FunctionsBoolean.Urn,
                ExtensionName = FunctionsBoolean.And,
                Arguments = [condition, read]
            };
        }
        var filter = new FilterRelation() { Input = firstUnion, Condition = condition! };
        var secondInput = JoinedTo(JoinedTo(filter, "b1"), "b2");
        var secondUnion = Union(secondInput, Padding("helper_b", secondInput.OutputLength - 1));
        var output = JoinedTo(secondUnion, "last");
        var plan = Write(output, output.OutputLength);
        return (plan, filter, secondUnion);
    }
}
