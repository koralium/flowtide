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
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void ASqlLookupReadInOneUnionArmDoesNotRepeatItsOtherArmsCarriedCopies()
    {
        Plan Make(bool marked)
        {
            var builder = new SqlPlanBuilder();
            var option = marked ? "WITH (FAST_GROWING = true)" : "";
            builder.Sql($@"
                CREATE TABLE lookup (k int, c0 string, c1 string);
                CREATE TABLE fact (k int, account int);
                CREATE VIEW lookups AS SELECT k, c0, c1 FROM lookup;
                INSERT INTO output
                SELECT f.k, l.c0 AS a, l.c1 AS b, NULL AS c, NULL AS d
                FROM fact f {option}
                LEFT JOIN lookups l ON f.account = l.k
                UNION ALL
                SELECT l.k, 'x' AS a, 'y' AS b, l.c0 AS c, l.c1 AS d
                FROM lookups l;");
            return PlanOptimizer.Optimize(builder.GetPlan());
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0]).report, "lookup");
        var marked = Of(Analyze(Make(true), sinkKeys: [0]).report, "lookup");

        Assert.Equal([1, 2], plain.Columns);
        Assert.Equal(plain.Columns, marked.Columns);
        Assert.False(plain.Admitted, plain.Reason);
        Assert.False(marked.Admitted, $"Copies {marked.Copies}; saving {marked.Saving}; cost {marked.Cost}; net {marked.Net}");
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
    }

    [Fact]
    public void ALookupReadInOneUnionArmDoesNotRepeatItsOtherArmsCarriedCopies()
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
            var repeated = new ProjectRelation()
            {
                Input = join,
                Expressions =
                [
                    new CastExpression() { Expression = new NullLiteral(), Type = new StringType() },
                    new CastExpression() { Expression = new NullLiteral(), Type = new StringType() }
                ],
                Emit = [0, 3, 4, 5, 6]
            };
            var independent = new ProjectRelation()
            {
                Input = Reference(),
                Expressions = [new StringLiteral() { Value = "x" }, new StringLiteral() { Value = "y" }],
                Emit = [0, 3, 4, 1, 2]
            };
            var plan = Write(Union(repeated, independent), 5);
            plan.Relations.Insert(0, source);
            return plan;
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0]).report, "lookup");
        var marked = Of(Analyze(Make(true), sinkKeys: [0]).report, "lookup");

        Assert.Equal([1, 2], plain.Columns);
        Assert.Equal(plain.Columns, marked.Columns);
        Assert.False(plain.Admitted, plain.Reason);
        Assert.Equal(2, plain.Copies);
        Assert.False(marked.Admitted, $"Copies {marked.Copies}; saving {marked.Saving}; cost {marked.Cost}; net {marked.Net}");
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
    }

    [Fact]
    public void ARepeatedLookupAliasStillCarriedByAUnionCountsItsGrowingRows()
    {
        var source = Wide("lookup", 6, new StringType());
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 7 };
        var joined = new MergeJoinRelation()
        {
            Left = Marked(Wide("fact", 1, new Int64Type())),
            Right = Reference(),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(2)],
            Emit = [0, 3, 4, 5, 6, 7, 8]
        };
        var first = new ProjectRelation()
        {
            Input = joined,
            Expressions = [],
            Emit = [0, 1, 2, 3, 4, 5, 6, 1, 2, 3, 4, 5, 6]
        };
        var second = new ProjectRelation()
        {
            Input = Reference(),
            Expressions = [new NullLiteral()],
            Emit = [0, 1, 2, 3, 4, 5, 6, 7, 7, 7, 7, 7, 7]
        };
        var union = Union(first, second);
        var plan = Write(union, 13);
        plan.Relations.Insert(0, source);
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        var lookup = Of(report, "lookup");

        Assert.Equal([1, 2, 3, 4, 5, 6], lookup.Columns);
        Assert.Equal([1, 2, 3, 4, 5, 6], report.Unions[union]);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, lookup.Copies);
    }
}
