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
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AFilterAboveAnInnerUnionKeepsTheOuterUnionsCarriedColumns()
    {
        CastExpression Null() => new() { Expression = new NullLiteral(), Type = new StringType() };
        ReferenceRelation Fact() => new() { RelationId = 0, ReferenceOutputLength = 13 };
        // c0 only, the rest null
        var first = new ProjectRelation() { Input = Fact(), Expressions = [Null()], Emit = [0, 1, 13] };
        // c0 and c1 behind a join, the rest null
        var narrow = new ProjectRelation() { Input = Fact(), Expressions = [], Emit = [0, 1, 2] };
        var second = new ProjectRelation() { Input = JoinedTo(narrow, "plain_dimension"), Expressions = [Null()], Emit = [0, 1, 2] };
        // c2 to c11, c0 and c1 null
        var third = new ProjectRelation() { Input = Fact(), Expressions = [Null()], Emit = [0, 13, 13] };
        for (int i = 0; i < 10; i++)
        {
            first.Emit.Add(13);
            second.Emit.Add(4);
            third.Emit.Add(3 + i);
        }
        // The filter reads c0 right above the inner union
        var filter = new FilterRelation()
        {
            Input = Union(first, second),
            Condition = Compare(FunctionsComparison.GreaterThan, Field(1), new StringLiteral() { Value = "m" })
        };
        var outer = Union(filter, third);
        var plan = Write(outer, 13);
        plan.Relations.Insert(0, Wide("fact", 12, new StringType()));
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");
        Assert.True(candidate.Admitted, candidate.Reason);
        Assert.Equal(12, candidate.Columns.Count);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // Counted at the sink: key, two values, one reference
        Assert.Equal(4, outer.OutputLength);
    }
}
