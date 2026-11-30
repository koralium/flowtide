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
    [InlineData(false)]
    [InlineData(true)]
    public void EqualUnionOriginsCanStillNeedTwoPhysicalReferences(bool nullHelper)
    {
        var read = Wide("fact", 2, new StringType());
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 3 };
        var joined = new MergeJoinRelation()
        {
            Left = Reference(),
            Right = Reference(),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)],
            Emit = [0, 1, 5]
        };
        var union = nullHelper ? Union(joined, Reference(), Padding("helper", 2)) : Union(joined, Reference());
        var plan = Write(union, 3);
        plan.Relations.Insert(0, read);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");
        Assert.True(candidate.Admitted, candidate.Reason);
        Assert.Equal(192, candidate.Saving);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        // Both counted sink columns still use references
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[1]).Input);
        Assert.Same(union, top.Input);
        Assert.Equal(2, top.Fetches.Count);
        Assert.All(union.Inputs, x => Assert.IsNotType<FetchRequiredColumnsRelation>(x));
    }
}
