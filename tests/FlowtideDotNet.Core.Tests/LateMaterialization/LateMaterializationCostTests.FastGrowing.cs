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
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static ReadRelation Marked(ReadRelation read)
    {
        read.Hint.Optimizations.Properties[LateMaterializationHints.FastGrowing] = "true";
        return read;
    }

    // Fact rows with a lookup's two texts, keyed sink
    private static Plan FactWithALookup(bool marked, Func<Relation, Relation>? overFact = null)
    {
        var fact = Wide("fact", 1, new Int64Type());
        Relation left = marked ? Marked(fact) : fact;
        left = overFact?.Invoke(left) ?? left;
        var join = new MergeJoinRelation()
        {
            Left = left,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(left.OutputLength)]
        };
        return Write(join, join.OutputLength);
    }

    [Fact]
    public void ALookupJoinedToAFastGrowingTableGetsItsStore()
    {
        var (plain, _, _) = Analyze(FactWithALookup(false), sinkKeys: [0]);
        var before = Of(plain, "lookup");
        Assert.False(before.Admitted);
        Assert.Empty(plain.Growing);

        var plan = FactWithALookup(true);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var lookup = Of(report, "lookup");
        Assert.True(lookup.Admitted, lookup.Reason);
        Assert.Equal(before.Columns, lookup.Columns);
        // Once in the join's input, many times in the sink
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, lookup.Copies);
        Assert.Equal(2 * 32 * (1 + LateMaterializationPass.Cost.Repeat), lookup.Saving);
        // A reference per copy, the store's row, the fetches
        Assert.Equal(8 * (1 + LateMaterializationPass.Cost.Repeat) + 24 + 16 * LateMaterializationPass.Cost.Repeat, lookup.Cost);
        Assert.Equal(["fact"], report.Growing);
        Assert.Contains("fast growing: fact", report.ToString());

        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions));
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
    }

    [Fact]
    public void AnAggregateOverTheFastGrowingTableDoesNotRepeatTheLookup()
    {
        // One row per group, however many rows the table gets
        Relation Grouped(Relation input) => new AggregateRelation()
        {
            Input = input,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(0), Field(1)] }]
        };
        var (plain, _, _) = Analyze(FactWithALookup(false, Grouped), sinkKeys: [0]);
        var (report, _, _) = Analyze(FactWithALookup(true, Grouped), sinkKeys: [0]);
        Assert.Equal(Of(plain, "lookup").Copies, Of(report, "lookup").Copies);
        Assert.Equal(Of(plain, "lookup").Admitted, Of(report, "lookup").Admitted);
        Assert.Equal(["fact"], report.Growing);
    }

    [Fact]
    public void AMarkSetToFalseIsNoMark()
    {
        var plan = FactWithALookup(true);
        ((ReadRelation)((MergeJoinRelation)((WriteRelation)plan.Relations[0]).Input).Left).Hint.Optimizations.Properties[LateMaterializationHints.FastGrowing] = "false";
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        Assert.Empty(report.Growing);
        Assert.False(Of(report, "lookup").Admitted);
    }
}
