// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(JoinComparisonType.LessThan)]
    [InlineData(JoinComparisonType.LessThanOrEqual)]
    [InlineData(JoinComparisonType.GreaterThan)]
    [InlineData(JoinComparisonType.GreaterThanOrEqual)]
    public void ARangeComparisonOnAGrowingKeyStillRepeatsTheLookup(JoinComparisonType comparison)
    {
        var plan = FactWithALookup(true);
        var join = (MergeJoinRelation)((WriteRelation)plan.Relations[0]).Input;
        join.LeftKeys = [Field(0)];
        join.ComparisonTypes = [comparison];

        var report = Analyze(plan, sinkKeys: [0]).report;

        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }

    [Fact]
    public void ARangeJoinDoesNotPreserveAGrowingSidesUniqueKey()
    {
        var expanded = new MergeJoinRelation()
        {
            Left = Marked(Wide("fact", 1, new Int64Type())),
            Right = Wide("ranges", 0),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(2)],
            ComparisonTypes = [JoinComparisonType.GreaterThan]
        };
        var join = new MergeJoinRelation()
        {
            Left = expanded,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };

        var report = Analyze(Write(join, join.OutputLength), sinkKeys: [0]).report;

        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }
}
