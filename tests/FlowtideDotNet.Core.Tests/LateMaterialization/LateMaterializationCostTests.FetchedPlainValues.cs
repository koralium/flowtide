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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void PlainValuesReadBehindAPlaceHaveTheRewrittenStoreCount(bool plain, bool readBoth)
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = Wide(plain ? "plaina" : "a", 2, new StringType()),
                Right = Wide("b", 2, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(3)],
                Emit = [1, 2, 4, 5]
            }
        };
        var third = Wide("c", 3, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = third,
                Type = JoinType.Inner,
                LeftKeys = readBoth ? [Field(0), Field(1)] : [Field(0)],
                RightKeys = readBoth ? [Field(4), Field(5)] : [Field(4)],
                Emit = [0, 1, 2, 3, 6, 7]
            }
        };
        var plan = KeyedSinkForReferenceOwnership(outer);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var estimated = report.MidPlan.Where(x => x.Admitted && (x.Positions.Count > 0 || x.References > 0))
            .Select(x => x.Positions.Count + x.References).Order().ToList();
        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>()
            .Select(x => x.RowStore!.StoredColumns.Count).Order().ToList();
        Assert.Equal(estimated, built);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void ParallelFetchesBehindAPlaceHaveTheRewrittenStoreCount(int keysGoingOn)
    {
        var (plan, _) = KeyReadBehindAPlace(keysGoingOn);
        var (report, connectors, functions) = Analyze(plan, parallelism: 2, sinkKeys: [0]);
        var estimated = report.MidPlan.Where(x => x.Admitted && (x.Positions.Count > 0 || x.References > 0))
            .Select(x => x.Positions.Count + x.References).Order().ToList();
        LateMaterializationPass.Run(plan, connectors, functions, 2,
            report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 2);
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>()
            .Select(x => x.RowStore!.StoredColumns.Count).Order().ToList();
        Assert.Equal(estimated, built);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void WholeRowJoinFetchesOfAliasesHaveTheRewrittenStoreCount(bool alias)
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
                Emit = alias ? [1, 3, 4, 1] : [1, 3, 4]
            }
        };
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = Wide("c", 2, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(inner.OutputLength + 1)],
                PostJoinFilter = new ScalarFunction()
                {
                    ExtensionUrn = "extension:test:rows",
                    ExtensionName = "is_odd",
                    Arguments = [Field(inner.OutputLength)]
                }
            }
        };
        var plan = KeyedSinkForReferenceOwnership(outer);
        var (_, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        functions.RegisterScalarFunctionWithExpression(
            "extension:test:rows", "is_odd", x => FlexBuffers.FlxValue.FromBytes(FlexBuffers.FlexBuffer.SingleValue(x.AsLong % 2 == 1)));
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        var estimated = report.MidPlan.Where(x => x.Admitted && (x.Positions.Count > 0 || x.References > 0))
            .Select(x => x.Positions.Count + x.References).Order().ToList();
        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>()
            .Select(x => x.RowStore!.StoredColumns.Count).Order().ToList();
        Assert.Equal(estimated, built);
    }
}
