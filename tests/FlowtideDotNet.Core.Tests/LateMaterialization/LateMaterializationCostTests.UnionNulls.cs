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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // A helper table's key, the rest null or a text
    private static ProjectRelation Padding(string table, int payload, Expression? value = null)
    {
        var project = new ProjectRelation() { Input = Wide(table, 1), Expressions = [], Emit = [0] };
        for (int i = 0; i < payload; i++)
        {
            project.Expressions.Add(value ?? new CastExpression() { Expression = new NullLiteral(), Type = new StringType() });
            project.Emit.Add(2 + i);
        }
        return project;
    }

    private static SetRelation Union(params Relation[] inputs)
    {
        return new SetRelation() { Operation = SetOperation.UnionAll, Inputs = inputs.ToList() };
    }

    [Fact]
    public void AUnionWithNullRowsCountsTheSinkBehindIt()
    {
        var plan = Write(Union(Wide("fact", 12, new StringType()), Padding("helper", 12)), 13);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);

        var fact = Of(report, "fact");
        Assert.True(fact.Admitted, fact.Reason);
        Assert.Equal(12, fact.Columns.Count);
        Assert.Equal(1, fact.Copies);
        Assert.Equal(12 * 32, fact.Saving);
        Assert.True(LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions) >= 1);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        // The sink takes the fetch under it as its own
        var union = Assert.IsType<SetRelation>(Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input).Input);
        Assert.Equal(2, union.OutputLength);
        Assert.NotNull(Assert.IsType<ReadRelation>(union.Inputs[0]).RowStore);
        var padded = Assert.IsType<ProjectRelation>(union.Inputs[1]);
        Assert.IsType<NullLiteral>(Assert.Single(padded.Expressions));
    }

    [Fact]
    public void AUnionWithOtherValuesStillReadsBeforeIt()
    {
        var plan = Write(Union(Wide("fact", 12, new StringType()), Padding("helper", 12, new StringLiteral() { Value = "x" })), 13);
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);

        var fact = Of(report, "fact");
        Assert.False(fact.Admitted);
        Assert.Equal(0, fact.Copies);
    }

    [Fact]
    public void OnlyTheColumnsThatAreNullElsewherePassAUnion()
    {
        var helper = Padding("helper", 12);
        helper.Expressions[3] = new StringLiteral() { Value = "x" };
        var plan = Write(Union(Wide("fact", 12, new StringType()), helper), 13);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);

        var fact = Of(report, "fact");
        Assert.True(fact.Admitted, fact.Reason);
        Assert.DoesNotContain(4, fact.Columns);
        Assert.Equal(11, fact.Columns.Count);
        Assert.True(LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions) >= 1);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        // The sink takes the fetch under it as its own
        var union = Assert.IsType<SetRelation>(Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input).Input);
        // The key, the column with values and one reference
        Assert.Equal(3, union.OutputLength);
    }

    [Fact]
    public void ANullBranchInFrontOfTheStoreIsPaddedToo()
    {
        var plan = Write(Union(Padding("helper", 12), Wide("fact", 12, new StringType()), Padding("other", 12)), 13);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);

        var fact = Of(report, "fact");
        Assert.True(fact.Admitted, fact.Reason);
        Assert.Equal(1, fact.Copies);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        // The sink takes the fetch under it as its own
        var union = Assert.IsType<SetRelation>(Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input).Input);
        Assert.Equal(2, union.OutputLength);
        Assert.All(union.Inputs, x => Assert.Equal(2, x.OutputLength));
    }
}
