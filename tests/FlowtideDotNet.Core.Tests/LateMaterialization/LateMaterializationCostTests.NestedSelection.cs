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
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SelectingColumnsCannotReverseWhichOuterUnionColumnsPass(bool keepUnusedColumn)
    {
        var source = Wide("fact", 8, new StringType());
        source.BaseSchema.Struct!.Types[1] = new Int64Type();
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 9 };
        var first = new ProjectRelation()
        {
            Input = Reference(),
            Expressions = [new NullLiteral()],
            Emit = [0, 1, 9, 9, 9, 9, 9, 9, 9]
        };
        var second = new ProjectRelation()
        {
            Input = Reference(),
            Expressions = [],
            Emit = [0, 2]
        };
        var joined = JoinedTo(second, "plain_dimension");
        var joinedColumns = new ProjectRelation()
        {
            Input = joined,
            Expressions = [new NullLiteral()],
            Emit = [0, 3, 1, 3, 3, 3, 3, 3, 3]
        };
        var inner = Union(first, joinedColumns);
        var innerColumns = new ProjectRelation()
        {
            Input = inner,
            Expressions = [],
            Emit = [0, 2, 3, 4, 5, 6, 7, 8]
        };
        var third = new ProjectRelation()
        {
            Input = Reference(),
            Expressions = [new NullLiteral()],
            Emit = [0, 9, 3, 4, 5, 6, 7, 8]
        };
        var outer = Union(innerColumns, third);
        var plan = Write(outer, 8);
        plan.Relations.Insert(0, source);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        Assert.Equal([2, 3, 4, 5, 6, 7, 8], candidate.Columns);
        var selection = keepUnusedColumn
            ? new Dictionary<Relation, List<int>>() { [source] = Enumerable.Range(1, 8).ToList() }
            : new Dictionary<Relation, List<int>>() { [source] = candidate.Columns };
        LateMaterializationPass.Run(plan, connectors, functions, 1, selection, unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[1]).Input);
        Assert.Same(outer, top.Input);
        var sinkFetch = Assert.Single(top.Fetches);
        // One text is held below the inner union
        long actualSaving = 32 + sinkFetch.Columns.Count * 32;
        if (keepUnusedColumn)
        {
            Assert.Equal(224, actualSaving);
        }
        else
        {
            Assert.Equal(actualSaving, candidate.Saving);
        }
    }
}
