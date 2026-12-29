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
    // A place gives a's text under two names, beside null rows
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void APlacesSecondNamePassesAUnionBesideNullRows(bool forceOn)
    {
        var a = Wide("a", 8, new StringType());
        var plain = Wide("plain_v", 4, new StringType());
        var join = new MergeJoinRelation()
        {
            Left = a,
            Right = plain,
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(9)],
            Emit = [0, 1, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        var union = Union(place, Padding("helper", 13));
        var plan = Write(FourJoins(union), 18);
        var (report, connectors, functions) = Analyze(plan);
        Assert.True(Of(report, "a").Admitted, report.ToString());
        var carried = report.Unions.GetValueOrDefault(union) ?? [];

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), forceOn ? null : report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // Both names sit behind one reference, nothing is read before
        Assert.False(FetchedBefore(union), $"carried [{string.Join(",", carried)}]; {report}");
    }

    // A self-join gives out its left side, one column twice
    [Fact]
    public void ASecondNameFromOneSideOfASelfJoinPassesAUnionBesideNullRows()
    {
        var a = Wide("a", 8, new StringType());
        ReferenceRelation Source() => new() { RelationId = 0, ReferenceOutputLength = 9 };
        var join = new MergeJoinRelation()
        {
            Left = Source(),
            Right = Source(),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(9)],
            Emit = [0, 1, 1, 2, 3, 4, 5, 6, 7, 8]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        var union = Union(place, Padding("helper", 9));
        var plan = Write(FourJoins(union), 14);
        plan.Relations.Insert(0, a);
        var (report, connectors, functions) = Analyze(plan);
        var carried = report.Unions.GetValueOrDefault(union) ?? [];

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The right side's copy is gone, one reference serves both names
        Assert.Contains(1, carried);
        Assert.Contains(2, carried);
        Assert.False(FetchedBefore(union), $"carried [{string.Join(",", carried)}]; {report}");
    }
}
