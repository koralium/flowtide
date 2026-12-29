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
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void ARepeatedLookupInAGroupLeafPaysForTheGroupCopy()
    {
        var first = ((WriteRelation)FactWithALookup(true).Relations[0]).Input;
        var leaf = new ProjectRelation() { Input = first, Expressions = [] };
        var second = new MergeJoinRelation()
        {
            Left = leaf,
            Right = Wide("other", 1, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(leaf.OutputLength)]
        };
        var third = new MergeJoinRelation()
        {
            Left = second,
            Right = Wide("last", 1, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(second.OutputLength)]
        };
        var plan = Write(third, third.OutputLength);
        Assert.Equal(1, MultiJoinMarker.Mark(plan, 8));
        Assert.Null(((MergeJoinRelation)first).MultiJoinGroup);
        Assert.Equal(second.MultiJoinGroup, third.MultiJoinGroup);

        var lookup = Of(Analyze(plan, sinkKeys: [0]).report, "lookup");

        Assert.Equal([1, 2], lookup.Columns);
        Assert.Equal(1 + 2 * LateMaterializationPass.Cost.Repeat, lookup.Copies);
        Assert.Equal(8 * (1 + 2 * LateMaterializationPass.Cost.Repeat) + 24 + 16 * LateMaterializationPass.Cost.Repeat, lookup.Cost);
    }
}
