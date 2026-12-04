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
    [Fact]
    public void ALowBarSurvivesUnionAdmissionAndDeclineLooks()
    {
        var source = Wide("plain_payload", 2, new StringType());
        Relation input = source;
        for (int join = 0; join < 3; join++)
        {
            input = new MergeJoinRelation()
            {
                Left = input,
                Right = Wide($"recursive_dim_{join}", join == 2 ? 1 : 0, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(input.OutputLength)]
            };
        }
        var union = Union(input, Padding("recursive_helper", input.OutputLength - 1));
        union.Emit = [0, 1, 2];
        var narrow = JoinedTo(JoinedTo(Wide("narrow", 2, new StringType()), "narrow_d1"), "narrow_d2");
        var plan = new Plan()
        {
            Relations =
            [
                union,
                Write(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 }, 3).Relations[0],
                Write(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 }, 3).Relations[0],
                Write(narrow, narrow.OutputLength).Relations[0]
            ]
        };
        var (atDefault, connectors, functions) = Analyze(plan);
        Assert.False(Of(atDefault, "narrow").Admitted);
        Assert.InRange(Of(atDefault, "narrow").Net, 40, 127);

        var lower = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: 40);
        Assert.Empty(lower.Skipped);
        Assert.True(Of(lower, "narrow").Admitted, lower.ToString());
        Assert.Equal(Of(atDefault, "narrow").Net, Of(lower, "narrow").Net);
        Assert.False(Assert.Single(lower.MidPlan, x => ReferenceEquals(x.Relation, source)).Admitted);
        Assert.True(!lower.Unions.TryGetValue(union, out var columns) || (!columns.Contains(1) && !columns.Contains(2)));

        LateMaterializationPass.Run(plan, connectors, functions, 1, lower.Selection(), lower.OwnStores(), lower.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
    }
}
