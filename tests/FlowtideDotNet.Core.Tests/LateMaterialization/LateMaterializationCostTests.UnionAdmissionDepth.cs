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
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(2, true, false)]
    [InlineData(4, true, false)]
    [InlineData(4, false, false)]
    [InlineData(12, true, true)]
    [InlineData(13, true, true)]
    [InlineData(13, false, true)]
    public void EveryAdmittedStorePassesItsLaterUnionAfterSeveralAdmissionWaves(int stages, bool estimatedUnions, bool keepWidth)
    {
        var source = Wide("plain_payload", 16, new StringType());
        Relation input = new MergeJoinRelation()
        {
            Left = source,
            Right = Wide("a1", 1, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(source.OutputLength)]
        };
        input = JoinedTo(JoinedTo(input, "a2"), "a3");
        input = Union(input, Padding("helper_a", input.OutputLength - 1));
        int stageWidth = input.OutputLength;
        var later = new List<(FilterRelation Filter, SetRelation Union)>();
        for (int stage = 1; stage < stages; stage++)
        {
            Expression? condition = null;
            for (int column = 1; column <= 16; column++)
            {
                var read = Compare(FunctionsComparison.Equal, Field(column), Field(column));
                condition = condition == null ? read : new ScalarFunction()
                {
                    ExtensionUrn = FunctionsBoolean.Urn,
                    ExtensionName = FunctionsBoolean.And,
                    Arguments = [condition, read]
                };
            }
            var filter = new FilterRelation() { Input = input, Condition = condition! };
            input = JoinedTo(JoinedTo(filter, "b" + stage + "a"), "b" + stage + "b");
            var union = Union(input, Padding("helper_b" + stage, input.OutputLength - 1));
            if (keepWidth)
            {
                union.Emit = Enumerable.Range(0, stageWidth).ToList();
            }
            later.Add((filter, union));
            input = union;
        }
        var output = JoinedTo(input, "last");
        var plan = Write(output, output.OutputLength);
        var (report, connectors, functions) = Analyze(plan);
        var final = later[^1];
        var own = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, final.Filter));
        Assert.True(own.Admitted, report.ToString());
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), estimatedUnions ? report.Unions : null);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.Contains(RowStorePlaces.Walk(plan.Relations), x => x is StoreDataColumnsRelation store && ReferenceEquals(store.Input, final.Filter));
        Assert.False(FetchedBefore(final.Union), $"Stage {stages - 1} stores its payload but fetches it before its padded union. Report allows [{string.Join(",", report.Unions.GetValueOrDefault(final.Union) ?? [])}]. {report}");
    }
}
