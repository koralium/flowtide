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
    [InlineData(true)]
    [InlineData(false)]
    public void AUnionOfDifferentCopiesBehindTwoPlacesDoesNotEstimateCarriedColumns(bool padding)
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
        if (padding)
        {
            union.Inputs.Add(Padding("helper", 2));
        }
        var plan = Write(union, 3);
        plan.Relations.Insert(0, new StoreDataColumnsRelation() { Input = place });
        plan.Relations.Insert(0, source);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var selected = report.Unions.TryGetValue(union, out var columns) ? columns.ToArray() : [];
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var write = Assert.IsType<WriteRelation>(plan.Relations[2]);
        Assert.NotEmpty(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        Assert.Same(union, write.Input);
        Assert.Equal(3, union.OutputLength);
        Assert.Equal(2, RowStorePlaces.Walk([union]).OfType<FetchRequiredColumnsRelation>().Count());
        Assert.DoesNotContain(1, selected);
        Assert.DoesNotContain(2, selected);
    }
}
