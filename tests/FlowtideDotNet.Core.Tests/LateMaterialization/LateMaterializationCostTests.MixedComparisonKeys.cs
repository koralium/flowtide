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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(true, 0, false)]
    [InlineData(false, 0, false)]
    [InlineData(true, 1, false)]
    [InlineData(false, 1, false)]
    [InlineData(true, 1, true)]
    [InlineData(false, 1, true)]
    public void EqualityOnTheGrowingKeyStillProvesOneRowBesideARange(bool factOnLeft, int equalityIndex, bool omitEquality)
    {
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        var lookup = Wide("lookup", 3, new StringType());
        lookup.BaseSchema.Struct!.Types[1] = new Int64Type();
        int first = equalityIndex == 0 ? 0 : 1;
        int second = 1 - first;
        var left = factOnLeft ? fact : lookup;
        var right = factOnLeft ? lookup : fact;
        var join = new MergeJoinRelation()
        {
            Left = left,
            Right = right,
            Type = JoinType.Inner,
            LeftKeys = [Field(first), Field(second)],
            RightKeys = [Field(left.OutputLength + first), Field(left.OutputLength + second)],
            ComparisonTypes = omitEquality ? [JoinComparisonType.LessThan]
                : equalityIndex == 0 ? [JoinComparisonType.Equal, JoinComparisonType.LessThan]
                : [JoinComparisonType.LessThan, JoinComparisonType.Equal]
        };
        var report = Analyze(Write(join, join.OutputLength), sinkKeys: [factOnLeft ? 0 : left.OutputLength]).report;
        Assert.Equal(2, Of(report, "lookup").Copies);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void EqualityOnOnlyPartOfAGrowingCompositeKeyStillRepeatsTheLookup(bool factOnLeft)
    {
        Relation fact = new NormalizationRelation()
        {
            Input = Marked(Wide("fact", 1, new Int64Type())),
            KeyIndex = [0, 1]
        };
        var lookup = Wide("lookup", 3, new StringType());
        lookup.BaseSchema.Struct!.Types[1] = new Int64Type();
        var left = factOnLeft ? fact : lookup;
        var right = factOnLeft ? lookup : fact;
        var join = new MergeJoinRelation()
        {
            Left = left,
            Right = right,
            Type = JoinType.Inner,
            LeftKeys = [Field(0), Field(1)],
            RightKeys = [Field(left.OutputLength), Field(left.OutputLength + 1)],
            ComparisonTypes = [JoinComparisonType.Equal, JoinComparisonType.LessThan]
        };
        var report = Analyze(Write(join, join.OutputLength), sinkKeys: [factOnLeft ? 0 : left.OutputLength]).report;
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }
}
