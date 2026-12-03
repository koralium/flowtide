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

using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, true)]
    public void AnUnreadAliasFetchedByAGroupStaysBehindItsReference(bool grouped, bool readBothNames, bool projected)
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new ProjectRelation()
            {
                Input = new MergeJoinRelation()
                {
                    Left = Wide("a", 2, new StringType()),
                    Right = Wide("b", 2, new StringType()),
                    Type = JoinType.Inner,
                    LeftKeys = [Field(0)],
                    RightKeys = [Field(3)]
                },
                Expressions = [Field(1)],
                Emit = [1, 2, 4, 5, 6]
            }
        };
        var third = Wide("c", 2, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        var fourth = Wide("d", 2, new StringType());
        fourth.BaseSchema.Struct!.Types[0] = new StringType();
        var first = new MergeJoinRelation()
        {
            Left = projected ? new ProjectRelation() { Input = inner, Expressions = [] } : inner,
            Right = third,
            Type = JoinType.Inner,
            LeftKeys = readBothNames ? [Field(0), Field(4)] : [Field(0)],
            RightKeys = readBothNames ? [Field(5), Field(5)] : [Field(5)],
            MultiJoinGroup = grouped ? 17 : null
        };
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = first,
                Right = fourth,
                Type = JoinType.Inner,
                LeftKeys = [Field(5)],
                RightKeys = [Field(8)],
                Emit = [1, 2, 3, 4, 6, 7, 9, 10],
                MultiJoinGroup = grouped ? 17 : null
            }
        };
        StoresMatchTheRewrite(KeyedSinkForReferenceOwnership(outer));
    }
}
