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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(JoinComparisonType.LessThan)]
    [InlineData(JoinComparisonType.GreaterThanOrEqual)]
    public void ATableJoinedOnARangeOfTheFastGrowingTablesKeyIsRepeated(JoinComparisonType comparison)
    {
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        var join = new MergeJoinRelation()
        {
            Left = fact,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Inner,
            // A range on the fact's key: many rows match
            LeftKeys = [Field(0)],
            RightKeys = [Field(fact.OutputLength)],
            ComparisonTypes = [comparison]
        };
        var (report, _, _) = Analyze(Write(join, join.OutputLength), sinkKeys: [0]);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }

    private static Plan FactWithALookupOnARange(bool range)
    {
        var builder = new SqlPlanBuilder();
        builder.Sql($@"
            CREATE TABLE fact (k int, n int);
            CREATE TABLE lookup (k int, a string, b string);
            INSERT INTO output
            SELECT f.k, l.a, l.b
            FROM fact f WITH (FAST_GROWING = true)
            INNER JOIN lookup l ON {(range ? "f.k < l.k" : "f.n = l.k")};");
        return PlanOptimizer.Optimize(builder.GetPlan());
    }

    [Fact]
    public void ASqlRangeOnTheFastGrowingTablesKeyRepeatsLikeAJoinOnAnotherColumn()
    {
        var onRange = Analyze(FactWithALookupOnARange(true), sinkKeys: [0]).report;
        var onColumn = Analyze(FactWithALookupOnARange(false), sinkKeys: [0]).report;
        Assert.Equal(Of(onColumn, "lookup").Copies, Of(onRange, "lookup").Copies);
    }
}
