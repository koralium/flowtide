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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void FetchingTheLastColumnLeavesNoReferenceForTheOuterPlace()
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = Wide("a", 1, new StringType()),
                Right = Wide("b", 2, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(2)],
                Emit = [1, 3, 4]
            }
        };
        var third = Wide("c", 2, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = third,
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(3)],
                Emit = [0, 1, 2, 4, 5]
            }
        };
        var keyed = new ProjectRelation()
        {
            Input = outer,
            Expressions = [new NumericLiteral() { Value = 1 }],
            Emit = [5, 0, 1, 2, 3, 4]
        };
        var plan = Write(keyed, 6);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var estimate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, outer));
        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var actual = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        Assert.Equal(actual.RowStore!.StoredColumns.Count, estimate.Positions.Count + estimate.References);
    }
}
