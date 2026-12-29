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
    // A place gives a's text twice, a group keeps one name
    private static Plan OneNameKeptInAGrowingGroup(bool keepSecond, bool grouped)
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new ProjectRelation()
            {
                Input = Wide("a", 2, new StringType()),
                Expressions = [Field(1)]
            }
        };
        var first = new MergeJoinRelation()
        {
            Left = inner,
            Right = Wide("c", 1, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(4)],
            Emit = keepSecond ? [0, 3, 2, 4, 5] : [0, 1, 2, 4, 5],
            MultiJoinGroup = grouped ? 1 : null
        };
        var second = new MergeJoinRelation()
        {
            Left = first,
            Right = Marked(Wide("g", 1, new Int64Type())),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(6)],
            MultiJoinGroup = grouped ? 1 : null
        };
        return Write(second, second.OutputLength);
    }

    private static string Estimate(LateMaterializationReport report)
    {
        var hosts = report.Hosts.OrderBy(x => x.Table).Select(x => $"{x.Table}: [{string.Join(",", x.Columns)}] copies {x.Copies} saving {x.Saving} cost {x.Cost} {x.Admitted}");
        var places = report.MidPlan.Select(x => $"place: [{string.Join(",", x.Positions)}] refs {x.References} saving {x.Saving} cost {x.Cost} {x.Admitted}");
        return string.Join("; ", hosts.Concat(places));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void WhichNameOfAPlaceColumnAGroupKeepsDoesNotChangeTheEstimate(bool grouped)
    {
        var keptFirst = Analyze(OneNameKeptInAGrowingGroup(false, grouped), sinkKeys: [0]).report;
        var keptSecond = Analyze(OneNameKeptInAGrowingGroup(true, grouped), sinkKeys: [0]).report;
        Assert.Equal(["g"], keptFirst.Growing);
        string first = Estimate(keptFirst), second = Estimate(keptSecond);
        Assert.True(first == second, $"first name kept: {first}\nsecond name kept: {second}");
    }
}
