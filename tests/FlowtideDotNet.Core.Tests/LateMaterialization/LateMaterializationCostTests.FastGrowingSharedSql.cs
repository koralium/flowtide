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
using FlowtideDotNet.Substrait.Sql;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void ASqlLookupUnionedWithMarkedRowsStillRepeatsAtAnotherMarkedJoin()
    {
        Plan Make(bool markedPadding)
        {
            var builder = new SqlPlanBuilder();
            var option = markedPadding ? "WITH (FAST_GROWING = true)" : "";
            builder.Sql($@"
                CREATE TABLE lookup (k int, c0 string, c1 string);
                CREATE TABLE facts1 (k int);
                CREATE TABLE facts2 (k int, account int);
                CREATE VIEW mixed AS
                SELECT k, c0, c1 FROM lookup
                UNION ALL SELECT k, NULL AS c0, NULL AS c1 FROM facts1 {option};
                INSERT INTO output
                SELECT u.k, u.c0, u.c1, f.k AS factkey FROM mixed u
                LEFT JOIN facts2 f WITH (FAST_GROWING = true) ON u.k = f.account;");
            return PlanOptimizer.Optimize(builder.GetPlan());
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0, 3]).report, "lookup");
        var markedReport = Analyze(Make(true), sinkKeys: [0, 3]).report;
        // The mark reached the analysis
        Assert.Equal(["facts1", "facts2"], markedReport.Growing);
        var marked = Of(markedReport, "lookup");

        Assert.Equal([1, 2], plain.Columns);
        Assert.Equal(plain.Columns, marked.Columns);
        Assert.True(plain.Admitted, plain.Reason);
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
        Assert.Equal(plain.Admitted, marked.Admitted);
    }

    [Fact]
    public void ASqlMarkedViewDoesNotRepeatItsOwnTextWhenJoinedToItsGroupedBranch()
    {
        Plan Make(bool marked)
        {
            var builder = new SqlPlanBuilder();
            var option = marked ? "WITH (FAST_GROWING = true)" : "";
            builder.Sql($@"
                CREATE TABLE fact (k int, c0 string, c1 string);
                CREATE VIEW facts AS SELECT k, c0, c1 FROM fact {option};
                INSERT INTO output
                SELECT f.k, f.c0, f.c1 FROM facts f
                LEFT JOIN (SELECT k, COUNT(*) AS n FROM facts GROUP BY k) g
                ON f.k = g.k;");
            return PlanOptimizer.Optimize(builder.GetPlan());
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0]).report, "fact");
        var markedReport = Analyze(Make(true), sinkKeys: [0]).report;
        // The mark reached the analysis
        Assert.NotEmpty(markedReport.Growing);
        var marked = Of(markedReport, "fact");

        Assert.Equal([1, 2], plain.Columns);
        Assert.Equal(plain.Columns, marked.Columns);
        Assert.False(plain.Admitted);
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
        Assert.Equal(plain.Cost, marked.Cost);
        Assert.Equal(plain.Admitted, marked.Admitted);
    }

    [Fact]
    public void ASqlProjectedAwayLookupDoesNotRepeatItsIndependentUnionBranch()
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
                SELECT f.k, NULL AS c0, NULL AS c1 FROM fact f {option}
                LEFT JOIN lookups l ON f.account = l.k
                UNION ALL
                SELECT l.k, l.c0, l.c1 FROM lookups l;");
            return PlanOptimizer.Optimize(builder.GetPlan());
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0]).report, "lookup");
        var markedReport = Analyze(Make(true), sinkKeys: [0]).report;
        // The mark reached the analysis
        Assert.NotEmpty(markedReport.Growing);
        var marked = Of(markedReport, "lookup");

        Assert.Equal([1, 2], plain.Columns);
        Assert.Equal(plain.Columns, marked.Columns);
        Assert.False(plain.Admitted);
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
        Assert.Equal(plain.Cost, marked.Cost);
        Assert.Equal(plain.Admitted, marked.Admitted);
    }
}
