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
    private static Plan FactWithGroupedOrNormalizedRows(bool marked, bool grouped, bool complete, JoinType type)
    {
        var fact = Wide("fact", 2, new Int64Type());
        Relation rows = grouped
            ? new AggregateRelation()
            {
                Input = Wide("plainlines", 2, new Int64Type()),
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(2)] }]
            }
            : new NormalizationRelation()
            {
                Input = Wide("plainlines", 2, new Int64Type()),
                KeyIndex = [1, 2]
            };
        int firstKey = fact.OutputLength + (grouped ? 0 : 1);
        var withRows = new MergeJoinRelation()
        {
            Left = marked ? Marked(fact) : fact,
            Right = rows,
            Type = type,
            LeftKeys = complete ? [Field(1), Field(2)] : [Field(1)],
            RightKeys = complete ? [Field(firstKey), Field(firstKey + 1)] : [Field(firstKey)]
        };
        var withLookup = new MergeJoinRelation()
        {
            Left = withRows,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(withRows.OutputLength)]
        };
        return Write(withLookup, withLookup.OutputLength);
    }

    [Theory]
    [InlineData(true, JoinType.Inner)]
    [InlineData(false, JoinType.Inner)]
    [InlineData(true, JoinType.Left)]
    [InlineData(false, JoinType.Left)]
    public void AGroupedCompositeKeyPreservesTheFactKeyOnlyWhenFullyJoined(bool complete, JoinType type)
    {
        var plain = Analyze(FactWithGroupedOrNormalizedRows(false, true, complete, type), sinkKeys: [0]).report;
        var marked = Analyze(FactWithGroupedOrNormalizedRows(true, true, complete, type), sinkKeys: [0]).report;
        Assert.Equal(2, Of(plain, "lookup").Copies);
        Assert.Equal(complete ? 2 : 1 + LateMaterializationPass.Cost.Repeat, Of(marked, "lookup").Copies);
    }

    [Theory]
    [InlineData(true, JoinType.Inner)]
    [InlineData(false, JoinType.Inner)]
    [InlineData(true, JoinType.Left)]
    [InlineData(false, JoinType.Left)]
    public void ANormalizedCompositeKeyPreservesTheFactKeyOnlyWhenFullyJoined(bool complete, JoinType type)
    {
        var plain = Analyze(FactWithGroupedOrNormalizedRows(false, false, complete, type), sinkKeys: [0]).report;
        var marked = Analyze(FactWithGroupedOrNormalizedRows(true, false, complete, type), sinkKeys: [0]).report;
        Assert.Equal(2, Of(plain, "lookup").Copies);
        Assert.Equal(complete ? 2 : 1 + LateMaterializationPass.Cost.Repeat, Of(marked, "lookup").Copies);
    }
}
