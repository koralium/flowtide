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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // A place under a union whose reader reads b's first text
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void APlaceUnderAUnionCountsNoReferenceTheUnionsReaderReadsRightAway(bool filtered)
    {
        var joined = new MergeJoinRelation()
        {
            Left = Wide("a", 4, new StringType()),
            Right = Wide("b", 4, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(5)]
        };
        var place = new StoreDataColumnsRelation() { Input = joined };
        var union = Union(place, Padding("helper", 9));
        Relation behind;
        if (filtered)
        {
            // The filter reads b's text, the join keeps the rest
            var filter = new FilterRelation()
            {
                Input = union,
                Condition = Compare(FunctionsComparison.NotEqual, Field(6), new StringLiteral() { Value = "x" })
            };
            behind = JoinedTo(filter, "d");
        }
        else
        {
            // Joined on b's text, the join keeps the rest
            behind = new MergeJoinRelation()
            {
                Left = union,
                Right = Wide("d", 0),
                Type = JoinType.Inner,
                LeftKeys = [Field(6)],
                RightKeys = [Field(10)]
            };
        }
        var plan = Write(behind, 11);
        var (report, connectors, functions) = Analyze(plan);
        // Its own columns and one reference per store it keeps
        var estimated = report.MidPlan.Where(x => ReferenceEquals(x.Relation, place) && x.Admitted).Sum(x => x.Positions.Count + x.References);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Where(x => ReferenceEquals(x.Input, joined)).Sum(x => x.RowStore!.StoredColumns.Count);
        Assert.Equal(estimated, built);
    }
}
