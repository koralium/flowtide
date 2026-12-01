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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Fact rows joined to their own group, one numbered relation
    private static Plan FactWithItsOwnGroup(bool marked)
    {
        var fact = Wide("fact", 2, new StringType());
        var join = new MergeJoinRelation()
        {
            Left = new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = 3 },
            Right = new AggregateRelation()
            {
                Input = new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = 3 },
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1)] }]
            },
            Type = JoinType.Inner,
            LeftKeys = [Field(1)],
            RightKeys = [Field(3)]
        };
        var plan = Write(join, join.OutputLength);
        plan.Relations.Add(marked ? Marked(fact) : fact);
        return plan;
    }

    [Fact]
    public void AFastGrowingTableJoinedToItsOwnGroupCountsItsOwnColumnsOnce()
    {
        var (plain, _, _) = Analyze(FactWithItsOwnGroup(false), sinkKeys: [0]);
        var (report, _, _) = Analyze(FactWithItsOwnGroup(true), sinkKeys: [0]);
        Assert.Equal(["fact"], report.Growing);
        Assert.NotEmpty(Of(plain, "fact").Columns);
        // The marked table's own columns count as before
        Assert.Equal(Of(plain, "fact").Copies, Of(report, "fact").Copies);
        Assert.Equal(Of(plain, "fact").Admitted, Of(report, "fact").Admitted);
    }

    // Transactions with their account's count, through a view used twice
    private static Plan TransactionsWithTheirAccountsCount(string option)
    {
        var builder = new SqlPlanBuilder();
        builder.Sql($@"
            CREATE TABLE transactions (k int, acc int, note string, memo string);
            CREATE VIEW tx AS SELECT k, acc, note, memo FROM transactions {option};
            INSERT INTO output
            SELECT t.k, t.note, t.memo, c.n FROM tx t
            INNER JOIN (SELECT acc, count(*) AS n FROM tx GROUP BY acc) c ON c.acc = t.acc;");
        return PlanOptimizer.Optimize(builder.GetPlan());
    }

    [Fact]
    public void AFastGrowingViewJoinedToItsOwnCountCountsItsOwnColumnsOnce()
    {
        var (plain, _, _) = Analyze(TransactionsWithTheirAccountsCount(""), sinkKeys: [0]);
        var (report, _, _) = Analyze(TransactionsWithTheirAccountsCount("WITH (FAST_GROWING = true)"), sinkKeys: [0]);
        Assert.Equal(["transactions"], report.Growing);
        Assert.NotEmpty(Of(plain, "transactions").Columns);
        Assert.Equal(Of(plain, "transactions").Copies, Of(report, "transactions").Copies);
        Assert.Equal(Of(plain, "transactions").Admitted, Of(report, "transactions").Admitted);
    }
}
