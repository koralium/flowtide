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
    [Fact]
    public void ABranchOfTheSameRowsWithANullColumnDoesNotCarryIt()
    {
        // The second branch keeps fact's reference, its last text is null
        var second = new ProjectRelation()
        {
            Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 13 },
            Expressions = [new CastExpression() { Expression = new NullLiteral(), Type = new StringType() }],
            Emit = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 13 }, second] };
        var plan = Write(union, 13);
        plan.Relations.Insert(0, Wide("fact", 12, new StringType()));
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);

        var fact = Of(report, "fact");
        Assert.True(fact.Admitted, fact.Reason);
        // The second branch's reference would read the text back
        Assert.DoesNotContain(12, fact.Columns);
        Assert.Equal(11, fact.Columns.Count);
        Assert.True(LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions) >= 1);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[1]).Input);
        Assert.Single(top.Fetches);
        Assert.Same(union, top.Input);
        // The key, one reference and the last text as a value
        Assert.Equal(3, union.OutputLength);
    }

    [Fact]
    public void AHelperThatKeepsAStoredColumnHasTheTextsReadBeforeTheUnion()
    {
        // Every column is stored, n too
        var fact = Wide("fact", 8, new StringType());
        fact.BaseSchema.Names.Insert(1, "n");
        fact.BaseSchema.Struct!.Types.Insert(1, new Int64Type());
        var helper = new ProjectRelation() { Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 10 }, Expressions = [], Emit = [0, 1] };
        for (int i = 0; i < 8; i++)
        {
            helper.Expressions.Add(new CastExpression() { Expression = new NullLiteral(), Type = new StringType() });
            helper.Emit.Add(10 + i);
        }
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 10 }, helper] };
        var plan = Write(union, 10);
        plan.Relations.Insert(0, fact);
        var (_, connectors, functions) = Analyze(plan, sinkKeys: [0]);

        Assert.True(LateMaterializationPass.Run(plan, connectors, functions, 1) >= 1);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The key, n's reference and eight texts as values
        Assert.Equal(10, union.OutputLength);
        Assert.IsType<FetchRequiredColumnsRelation>(union.Inputs[0]);
    }

    [Fact]
    public void ColumnsEveryInputHoldsShareOneReferenceBelowTheUnion()
    {
        // The join keeps fact's seven texts, c6 is never read
        var joined = JoinedTo(Wide("fact", 7, new StringType()), "plain_dimension");
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 9 };
        var first = new ProjectRelation() { Input = Reference(), Expressions = [], Emit = [0, 1, 2, 3, 4, 5, 6] };
        // c5 has a value in the second branch
        var second = new ProjectRelation() { Input = Reference(), Expressions = [new StringLiteral() { Value = "x" }], Emit = [0, 1, 2, 3, 4, 5, 9] };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [first, second] };
        var plan = Write(union, 7);
        plan.Relations.Insert(0, joined);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        Assert.Equal([1, 2, 3, 4, 5, 6, 7], candidate.Columns);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The key, one reference and c5 as a value
        Assert.Equal(3, union.OutputLength);
        // Key index, references at join and sink, two fetches
        Assert.Equal(24 + 2 * 8 + 2 * 16, candidate.Cost);
    }
}
