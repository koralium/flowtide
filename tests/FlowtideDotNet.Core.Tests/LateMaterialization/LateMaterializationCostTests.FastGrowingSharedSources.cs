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

using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AProjectedAwayLookupDoesNotRepeatItsIndependentUnionBranch()
    {
        Plan Make(bool marked)
        {
            var source = Wide("lookup", 2, new StringType());
            ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 3 };
            var fact = Wide("fact", 1, new Int64Type());
            var join = new MergeJoinRelation()
            {
                Left = marked ? Marked(fact) : fact,
                Right = Reference(),
                Type = JoinType.Left,
                LeftKeys = [Field(1)],
                RightKeys = [Field(2)]
            };
            var padding = new ProjectRelation()
            {
                Input = join,
                Expressions =
                [
                    new CastExpression() { Expression = new NullLiteral(), Type = new StringType() },
                    new CastExpression() { Expression = new NullLiteral(), Type = new StringType() }
                ],
                Emit = [0, 5, 6]
            };
            var plan = Write(Union(padding, Reference()), 3);
            plan.Relations.Insert(0, source);
            return plan;
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0]).report, "lookup");
        var marked = Of(Analyze(Make(true), sinkKeys: [0]).report, "lookup");

        Assert.Equal([1, 2], plain.Columns);
        Assert.Equal(plain.Columns, marked.Columns);
        Assert.False(plain.Admitted);
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
        Assert.Equal(plain.Cost, marked.Cost);
        Assert.Equal(plain.Admitted, marked.Admitted);
    }

    [Fact]
    public void ALookupUnionedWithMarkedRowsStillRepeatsWhenJoinedToAnotherMarkedTable()
    {
        Plan Make(bool markedPadding)
        {
            var padded = Padding("facts1", 2);
            if (markedPadding)
            {
                Marked((ReadRelation)padded.Input);
            }
            var union = Union(Wide("lookup", 2, new StringType()), padded);
            var join = new MergeJoinRelation()
            {
                Left = union,
                Right = Marked(Wide("facts2", 1, new Int64Type())),
                Type = JoinType.Left,
                LeftKeys = [Field(0)],
                RightKeys = [Field(4)]
            };
            return Write(join, join.OutputLength);
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0, 3]).report, "lookup");
        var marked = Of(Analyze(Make(true), sinkKeys: [0, 3]).report, "lookup");

        Assert.Equal([1, 2], plain.Columns);
        Assert.Equal(plain.Columns, marked.Columns);
        Assert.True(plain.Admitted, plain.Reason);
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
        Assert.Equal(plain.Admitted, marked.Admitted);
    }

    [Fact]
    public void AFastGrowingSourcesOwnTextIsNotRepeatedByItsGroupedBranch()
    {
        Plan Make(bool marked)
        {
            var source = Wide("fact", 2, new StringType());
            ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 3 };
            var keys = new ProjectRelation() { Input = Reference(), Expressions = [], Emit = [0] };
            var groups = new AggregateRelation()
            {
                Input = keys,
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(0)] }]
            };
            var join = new MergeJoinRelation()
            {
                Left = Reference(),
                Right = groups,
                Type = JoinType.Left,
                LeftKeys = [Field(0)],
                RightKeys = [Field(3)],
                Emit = [0, 1, 2]
            };
            var plan = Write(join, 3);
            plan.Relations.Insert(0, marked ? Marked(source) : source);
            return plan;
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0]).report, "fact");
        var marked = Of(Analyze(Make(true), sinkKeys: [0]).report, "fact");

        Assert.Equal([1, 2], plain.Columns);
        Assert.Equal(plain.Columns, marked.Columns);
        Assert.False(plain.Admitted);
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
        Assert.Equal(plain.Cost, marked.Cost);
        Assert.Equal(plain.Admitted, marked.Admitted);
    }
}
