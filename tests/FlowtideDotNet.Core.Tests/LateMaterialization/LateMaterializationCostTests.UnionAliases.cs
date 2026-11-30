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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AliasesWithTheSameNullInputsShareOneReferenceCharge()
    {
        var source = Wide("fact", 6, new StringType());
        var first = new ProjectRelation()
        {
            Input = source,
            Expressions = [],
            Emit = [0, 1, 1, 2, 3, 4, 5, 6]
        };
        var second = new ProjectRelation()
        {
            Input = Wide("plain_helper", 0),
            Expressions = [new NullLiteral()],
            Emit = [0, 1, 1, 1, 1, 1, 1, 1]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [first, second] };
        var plan = Write(union, 8);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        Assert.Equal([1, 2, 3, 4, 5, 6], candidate.Columns);
        LateMaterializationPass.Run(plan, connectors, functions, 1,
            new Dictionary<Relation, List<int>>() { [source] = candidate.Columns }, unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input);
        Assert.Same(union, top.Input);
        Assert.Single(top.Fetches);
        Assert.Equal(2, union.OutputLength);
        Assert.Equal(6 * 32, candidate.Saving);
        Assert.Equal(24 + 8 + 16, candidate.Cost);
        Assert.True(candidate.Admitted, candidate.Reason);
    }

    [Fact]
    public void ASecondNameThatIsNullInOneInputIsReadBeforeTheUnion()
    {
        var source = Wide("fact", 6, new StringType());
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 7 };
        var first = new ProjectRelation()
        {
            Input = Reference(),
            Expressions = [],
            Emit = [0, 1, 2, 3, 4, 5, 6, 1, 2, 3, 4, 5, 6]
        };
        var second = new ProjectRelation()
        {
            Input = Reference(),
            Expressions = [new NullLiteral()],
            Emit = [0, 1, 2, 3, 4, 5, 6, 7, 7, 7, 7, 7, 7]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [first, second] };
        var plan = Write(union, 13);
        plan.Relations.Insert(0, source);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        Assert.Equal([1, 2, 3, 4, 5, 6], candidate.Columns);
        LateMaterializationPass.Run(plan, connectors, functions, 1,
            new Dictionary<Relation, List<int>>() { [source] = candidate.Columns }, unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[1]).Input);
        Assert.Same(union, top.Input);
        Assert.Single(top.Fetches);
        // The key, one reference and the six second names as values
        Assert.Equal(8, union.OutputLength);
        Assert.IsType<FetchRequiredColumnsRelation>(union.Inputs[0]);
        // Key index, sink reference and fetch, the union's read
        Assert.Equal(24 + 8 + 16 + 16, candidate.Cost);
    }
}
