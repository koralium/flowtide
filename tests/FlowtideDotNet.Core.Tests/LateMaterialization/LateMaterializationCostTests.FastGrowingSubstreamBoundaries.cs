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

using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private sealed class SubstreamProjectionScan : OptimizerBaseVisitor
    {
        public bool ProjectionBeforeJoin { get; private set; }

        public override Relation VisitMergeJoinRelation(MergeJoinRelation join, object state)
        {
            foreach (var side in new[] { join.Left, join.Right })
            {
                var input = side is FilterRelation filter ? filter.Input : side;
                if (input is ProjectRelation project &&
                    project.Input is SubstreamExchangeReferenceRelation &&
                    project.Expressions.Count(x => x is CastExpression) == 2)
                {
                    ProjectionBeforeJoin = true;
                }
            }
            return base.VisitMergeJoinRelation(join, state);
        }
    }

    [Fact]
    public void ASqlSubstreamProjectionDoesNotTurnUnknownRowsIntoALookup()
    {
        Plan Make(bool marked)
        {
            var builder = new SqlPlanBuilder();
            var option = marked ? "WITH (FAST_GROWING = true)" : "";
            builder.Sql($@"
                CREATE TABLE remote_source (k int, c0 string, c1 string);
                CREATE TABLE refunds (k int, account int);
                SUBSTREAM a;
                CREATE VIEW remote_rows WITH (DISTRIBUTED = true, SCATTER_BY = k, PARTITION_COUNT = 1) AS
                SELECT k, c0, c1 FROM remote_source;
                SUBSTREAM b;
                INSERT INTO output
                SELECT r.k, p.a, p.b
                FROM refunds r {option}
                LEFT JOIN (
                    SELECT k, CAST(c0 AS string) AS a, CAST(c1 AS string) AS b
                    FROM remote_rows WITH (PARTITION_ID = 0)
                ) p ON r.account = p.k;");
            var plan = PlanOptimizer.Optimize(builder.GetPlan());
            var scan = new SubstreamProjectionScan();
            scan.VisitPlan(plan);
            Assert.True(scan.ProjectionBeforeJoin, SubstraitSerializer.SerializeToJson(plan));
            return plan;
        }

        var (plain, _, _) = Analyze(Make(false), sinkKeys: [0]);
        var (marked, _, _) = Analyze(Make(true), sinkKeys: [0]);

        Assert.Equal(["refunds"], marked.Growing);
        Assert.False(plain.MidPlan.Any(x => x.Admitted));
        Assert.True(marked.MidPlan.All(x => !x.Admitted), string.Join("; ", marked.MidPlan.Select(x =>
            $"{x.Producer}: saving {x.Saving}, cost {x.Cost}, net {x.Net}, admitted {x.Admitted}")));
    }

    [Theory]
    [InlineData(false, "direct")]
    [InlineData(true, "direct")]
    [InlineData(false, "project")]
    [InlineData(true, "project")]
    public void RowsFromAnotherSubstreamRemainUnknownAfterPassThrough(bool pull, string wrapper)
    {
        Plan Make(bool marked)
        {
            Relation remote = pull
                ? new PullExchangeReferenceRelation() { SubStreamName = "a", ReferenceOutputLength = 3, ExchangeTargetId = 0 }
                : new SubstreamExchangeReferenceRelation() { SubStreamName = "a", ReferenceOutputLength = 3, ExchangeTargetId = 0 };
            if (wrapper == "project")
            {
                remote = new ProjectRelation()
                {
                    Input = remote,
                    Expressions =
                    [
                        new CastExpression() { Expression = Field(1), Type = new StringType() },
                        new CastExpression() { Expression = Field(2), Type = new StringType() }
                    ],
                    Emit = [0, 3, 4]
                };
            }
            var refunds = Wide("refunds", 1, new Int64Type());
            var join = new MergeJoinRelation()
            {
                Left = remote,
                Right = marked ? Marked(refunds) : refunds,
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(4)]
            };
            return Write(join, join.OutputLength);
        }

        var (plain, _, _) = Analyze(Make(false), sinkKeys: [0]);
        var (marked, _, _) = Analyze(Make(true), sinkKeys: [0]);

        Assert.Equal(["refunds"], marked.Growing);
        Assert.False(plain.MidPlan.Any(x => x.Admitted));
        Assert.True(marked.MidPlan.All(x => !x.Admitted), string.Join("; ", marked.MidPlan.Select(x =>
            $"{x.Producer}: saving {x.Saving}, cost {x.Cost}, net {x.Net}, admitted {x.Admitted}")));
    }
}
