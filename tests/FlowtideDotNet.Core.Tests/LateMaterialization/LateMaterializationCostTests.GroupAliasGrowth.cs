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

using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void KeepingEitherNameInsideAGroupPreservesRepeatedCopies(bool marked)
    {
        Plan Make(bool secondName)
        {
            var fact = Wide("fact", 1, new Int64Type());
            if (marked)
            {
                Marked(fact);
            }
            var inner = new StoreDataColumnsRelation()
            {
                Input = new ProjectRelation()
                {
                    Input = new MergeJoinRelation()
                    {
                        Left = fact,
                        Right = Wide("lookup", 2, new StringType()),
                        Type = JoinType.Left,
                        LeftKeys = [Field(1)],
                        RightKeys = [Field(2)]
                    },
                    Expressions = [Field(3)],
                    Emit = [0, 1, 3, 4, 5]
                }
            };
            var first = new MergeJoinRelation()
            {
                Left = inner,
                Right = Wide("c", 1, new StringType()),
                Type = JoinType.Left,
                LeftKeys = [Field(0)],
                RightKeys = [Field(5)],
                Emit = [0, 1, secondName ? 4 : 2, 3, 5, 6],
                MultiJoinGroup = 17
            };
            var last = new MergeJoinRelation()
            {
                Left = first,
                Right = Wide("d", 1, new StringType()),
                Type = JoinType.Left,
                LeftKeys = [Field(0)],
                RightKeys = [Field(6)],
                MultiJoinGroup = 17
            };
            return KeyedSinkForReferenceOwnership(last);
        }
        var (original, _, _) = Analyze(Make(false), sinkKeys: [0]);
        var (alias, _, _) = Analyze(Make(true), sinkKeys: [0]);
        // Kept by its join, by the group's input and by the sink
        Assert.Equal(64L * (marked ? 2049 : 3), Of(original, "lookup").Saving);
        Assert.Equal(original.Hosts.Select(x => (x.Copies, x.Saving, x.Cost)), alias.Hosts.Select(x => (x.Copies, x.Saving, x.Cost)));
        Assert.Equal(original.MidPlan.Select(x => (x.Saving, x.Cost)), alias.MidPlan.Select(x => (x.Saving, x.Cost)));
    }
}
