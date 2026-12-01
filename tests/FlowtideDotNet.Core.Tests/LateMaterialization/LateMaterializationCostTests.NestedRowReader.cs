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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AWholeRowReaderLeavesItsReferencesOutsideThePlace()
    {
        var join = new MergeJoinRelation()
        {
            Left = Wide("a", 2, new StringType()),
            Right = Wide("b", 2, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        var filter = new FilterRelation()
        {
            Input = place,
            Condition = new ScalarFunction()
            {
                ExtensionUrn = "extension:test:rows",
                ExtensionName = "is_odd",
                Arguments = [Field(0)]
            }
        };
        var plan = Write(new ProjectRelation() { Input = filter, Expressions = [Field(0)] }, 7);
        var (_, connectors, functions) = Analyze(plan);
        functions.RegisterScalarFunctionWithExpression(
            "extension:test:rows", "is_odd", x => FlexBuffers.FlxValue.FromBytes(FlexBuffers.FlexBuffer.SingleValue(x.AsLong % 2 == 1)));
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        Assert.True(Of(report, "a").Admitted);
        Assert.True(Of(report, "b").Admitted);
        Assert.Contains(report.MidPlan, x => ReferenceEquals(x.Relation, place) && x.Admitted);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        // The row reader needs every stored column immediately
        var fetch = Assert.IsType<FetchRequiredColumnsRelation>(filter.Input);
        Assert.NotEmpty(fetch.Fetches);
        for (int f = 0; f < fetch.Fetches.Count; f++)
        {
            Assert.False(fetch.ReferenceIsFetched(f, out _, out _), SubstraitSerializer.SerializeToJson(plan));
        }
    }
}
