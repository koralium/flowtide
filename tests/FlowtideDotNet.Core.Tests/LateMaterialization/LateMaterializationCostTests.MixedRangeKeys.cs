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
    // The fact's key with =, another column with a range
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnEqualKeyBesideARangeStillMeetsOneRowEach(bool rangeFirst)
    {
        Plan Mixed(bool marked)
        {
            var plan = FactWithALookup(marked);
            var join = (MergeJoinRelation)((WriteRelation)plan.Relations[0]).Input;
            join.LeftKeys = rangeFirst ? [Field(1), Field(0)] : [Field(0), Field(1)];
            join.RightKeys = rangeFirst ? [Field(3), Field(2)] : [Field(2), Field(3)];
            join.ComparisonTypes = rangeFirst ? [JoinComparisonType.LessThan, JoinComparisonType.Equal] : [JoinComparisonType.Equal, JoinComparisonType.LessThan];
            return plan;
        }
        var plain = Analyze(Mixed(false), sinkKeys: [0]).report;
        var report = Analyze(Mixed(true), sinkKeys: [0]).report;
        Assert.Equal(["fact"], report.Growing);
        Assert.True(Of(plain, "lookup").Copies > 0);
        Assert.Equal(Of(plain, "lookup").Copies, Of(report, "lookup").Copies);
    }

    // The growing table right of a range keeps no key
    [Fact]
    public void ARangeJoinDoesNotPreserveTheKeyOfAGrowingRightSide()
    {
        var expanded = new MergeJoinRelation()
        {
            Left = Wide("ranges", 0),
            Right = Marked(Wide("fact", 1, new Int64Type())),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(1)],
            ComparisonTypes = [JoinComparisonType.GreaterThan]
        };
        var join = new MergeJoinRelation()
        {
            Left = expanded,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(3)]
        };

        var report = Analyze(Write(join, join.OutputLength), sinkKeys: [0]).report;

        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }
}
