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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void ATableJoinedOnTheFastGrowingTablesKeyIsNotRepeated()
    {
        var (plain, _, _) = Analyze(FactWithItsRefunds(false, false), sinkKeys: [0]);
        var (report, _, _) = Analyze(FactWithItsRefunds(true, false), sinkKeys: [0]);
        Assert.Equal(["fact"], report.Growing);
        // A refund meets one fact row: counted as without the mark
        Assert.Equal(Of(plain, "refunds").Copies, Of(report, "refunds").Copies);
        Assert.Equal(Of(plain, "refunds").Admitted, Of(report, "refunds").Admitted);
    }

    [Fact]
    public void ATableJoinedOnAnotherColumnOfTheFastGrowingTableIsRepeated()
    {
        // The fact's second column is no key
        var (report, _, _) = Analyze(FactWithALookup(true), sinkKeys: [0]);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }

    private static Plan OrdersWithTheirLineTotals(bool marked, bool onKey)
    {
        var builder = new SqlPlanBuilder();
        var option = marked ? "WITH (FAST_GROWING = true)" : "";
        builder.Sql($@"
            CREATE TABLE orders (k int, customer int, note string);
            CREATE TABLE lines (k int, orderid int, product string, memo string);
            INSERT INTO output
            SELECT o.k, o.note, t.product, t.memo
            FROM orders o {option}
            LEFT JOIN (SELECT orderid, min(product) AS product, max(memo) AS memo FROM lines GROUP BY orderid) t
            ON t.orderid = {(onKey ? "o.k" : "o.customer")};");
        return PlanOptimizer.Optimize(builder.GetPlan());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AGroupedSubqueryIsRepeatedOnlyWhenNotJoinedOnTheKey(bool onKey)
    {
        var plain = Analyze(OrdersWithTheirLineTotals(false, onKey), sinkKeys: [0]).report;
        var report = Analyze(OrdersWithTheirLineTotals(true, onKey), sinkKeys: [0]).report;
        Assert.Equal(["orders"], report.Growing);
        long before = plain.MidPlan.Sum(x => x.Saving);
        long after = report.MidPlan.Sum(x => x.Saving);
        if (onKey)
        {
            // One group an order: the mark changes nothing for it
            Assert.Equal(before, after);
        }
        else
        {
            Assert.True(before > 0 && after > before * 100, $"{after} against {before}");
        }
    }
}
