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
    // a joined to b, maybe a place, then c
    private static (Plan Plan, Relation? Place) TwoTablesThenAThird(bool placed)
    {
        Relation joined = new MergeJoinRelation() { Left = Wide("a", 2, new StringType()), Right = Wide("b", 2, new StringType()), Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(3)] };
        Relation? place = null;
        if (placed)
        {
            place = joined = new StoreDataColumnsRelation() { Input = joined };
        }
        var second = new MergeJoinRelation() { Left = joined, Right = Wide("c", 2, new StringType()), Type = JoinType.Left, LeftKeys = [Field(3)], RightKeys = [Field(6)] };
        return (Write(second, 9), place);
    }

    [Fact]
    public void APlaceHoldsTheReferencesThatPassItInTheSitesBehind()
    {
        var (plain, _, _) = Analyze(TwoTablesThenAThird(false).Plan, sinkKeys: [0]);
        var (plan, place) = TwoTablesThenAThird(true);
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        var candidate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, place));
        Assert.True(candidate.Admitted);
        Assert.Equal(2, candidate.References);
        foreach (var table in new[] { "a", "b" })
        {
            var before = Of(plain, table);
            var after = Of(report, table);
            // The copies are saved as before, by the same columns
            Assert.Equal(before.Columns, after.Columns);
            Assert.Equal(before.Saving, after.Saving);
            // Counted as without the place, the place has the credit
            Assert.Equal(before.Cost, after.Cost);
        }
        // c joins behind the place, nothing changes for it
        Assert.Equal(Of(plain, "c").Cost, Of(report, "c").Cost);
        // The place saves two references in two sites
        Assert.True(candidate.Saving >= 2 * 2 * LateMaterializationPass.Cost.Reference, candidate.Saving.ToString());
    }

    [Fact]
    public void AReferenceReadRightBehindThePlaceIsCountedInTheRow()
    {
        Plan Make(bool placed, out Relation? place)
        {
            Relation joined = new MergeJoinRelation() { Left = Wide("a", 2, new StringType()), Right = Wide("b", 2, new StringType()), Type = JoinType.Inner, LeftKeys = [Field(0)], RightKeys = [Field(3)] };
            place = null;
            if (placed)
            {
                place = joined = new StoreDataColumnsRelation() { Input = joined };
            }
            // The filter right behind reads b's first text
            var filter = new FilterRelation()
            {
                Input = joined,
                Condition = Compare(FlowtideDotNet.Substrait.FunctionExtensions.FunctionsComparison.NotEqual, Field(4), new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = "x" })
            };
            return Write(filter, 6);
        }
        var (plain, _, _) = Analyze(Make(false, out _), sinkKeys: [0]);
        var (report, _, _) = Analyze(Make(true, out var place), sinkKeys: [0]);
        var candidate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, place));
        // Only a's reference goes into the place's store
        Assert.Equal(1, candidate.References);
        // b's reference stays in the rows, held where it was
        Assert.Equal(Of(plain, "b").Cost, Of(report, "b").Cost);
        Assert.Equal(Of(plain, "a").Cost, Of(report, "a").Cost);
    }
}
