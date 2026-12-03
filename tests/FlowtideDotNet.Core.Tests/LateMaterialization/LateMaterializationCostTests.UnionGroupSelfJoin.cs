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
    // A self-join inside a multi-join group, both copies in one place
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ASelfJoinsTwoCopiesInAMultiJoinGroupAreToldApart(bool padded)
    {
        var source = Wide("fact", 3, new StringType());
        source.BaseSchema.Struct!.Types[1] = new Int64Type();
        ReferenceRelation SourceReference() => new() { RelationId = 0, ReferenceOutputLength = 4 };
        var inner = new MergeJoinRelation()
        {
            Left = SourceReference(), Right = SourceReference(), Type = JoinType.Inner,
            LeftKeys = [Field(1)], RightKeys = [Field(5)], MultiJoinGroup = 1
        };
        var outer = new MergeJoinRelation()
        {
            Left = inner, Right = Wide("v", 0), Type = JoinType.Inner,
            LeftKeys = [Field(0)], RightKeys = [Field(8)], MultiJoinGroup = 1,
            Emit = [0, 2, 3, 6, 7]
        };
        var place = new StoreDataColumnsRelation() { Input = outer };
        ReferenceRelation PlaceReference() => new() { RelationId = 1, ReferenceOutputLength = 5 };
        var first = new ProjectRelation() { Input = PlaceReference(), Expressions = [], Emit = [0, 1, 2] };
        var second = new ProjectRelation() { Input = PlaceReference(), Expressions = [], Emit = [0, 3, 4] };
        var union = padded ? Union(first, second, Padding("helper", 2)) : Union(first, second);
        var plan = Write(union, 3);
        plan.Relations.Insert(0, place);
        plan.Relations.Insert(0, source);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var selected = report.Unions.TryGetValue(union, out var columns) ? columns.ToArray() : [];
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The place keeps both references, each input reads its own
        var stored = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        Assert.Equal(2, stored.RowStore!.StoredColumns.Count);
        Assert.Equal(2, RowStorePlaces.Walk([union]).OfType<FetchRequiredColumnsRelation>().Count());
        Assert.DoesNotContain(1, selected);
        Assert.DoesNotContain(2, selected);
    }

    // Two copies of one column meet in a plain union
    [Fact]
    public void TwoNestedCopiesInAUnionWithoutNullRowsAreCountedAsRead()
    {
        var source = Wide("fact", 3, new StringType());
        source.BaseSchema.Struct!.Types[1] = new Int64Type();
        ReferenceRelation SourceReference() => new() { RelationId = 0, ReferenceOutputLength = 4 };
        var place = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = SourceReference(), Right = SourceReference(), Type = JoinType.Left,
                LeftKeys = [Field(1)], RightKeys = [Field(5)], Emit = [0, 2, 3, 6, 7]
            }
        };
        ReferenceRelation PlaceReference() => new() { RelationId = 1, ReferenceOutputLength = 5 };
        var union = Union(
            new ProjectRelation() { Input = PlaceReference(), Expressions = [], Emit = [0, 1, 2] },
            new ProjectRelation() { Input = PlaceReference(), Expressions = [], Emit = [0, 3, 4] });
        var plan = Write(union, 3);
        plan.Relations.Insert(0, place);
        plan.Relations.Insert(0, source);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var fact = Of(report, "fact");
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The rewrite reads both copies before the union
        Assert.Equal(2, RowStorePlaces.Walk([union]).OfType<FetchRequiredColumnsRelation>().Count());
        Assert.True(fact.Fetches > 0, report.ToString());
    }
}
