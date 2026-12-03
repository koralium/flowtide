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

using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // A multi join reads one of a column's two names
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnUnreadSecondNameInAMultiJoinGroupStaysBehindItsReference(bool ownValue)
    {
        // The place gives a's text twice, or its own value
        Expression twice = ownValue ? new StringLiteral() { Value = "x" } : Field(1);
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
                Expressions = [twice],
                Emit = [6, 2, 4, 5, 6]
            }
        };
        var third = Wide("c", 2, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        var first = new MergeJoinRelation()
        {
            Left = inner,
            Right = third,
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(5)],
            MultiJoinGroup = 1
        };
        var fourth = Wide("d", 1, new StringType());
        fourth.BaseSchema.Struct!.Types[0] = new StringType();
        var second = new MergeJoinRelation()
        {
            Left = first,
            Right = fourth,
            Type = JoinType.Inner,
            LeftKeys = [Field(5)],
            RightKeys = [Field(8)],
            MultiJoinGroup = 1,
            Emit = [1, 2, 3, 4, 6, 7, 9]
        };
        var outer = new StoreDataColumnsRelation() { Input = second };
        StoresMatchTheRewrite(KeyedSinkForReferenceOwnership(outer));
    }

    // The same shape with a plain join, the fixed path
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnUnreadSecondNameInAPlainJoinStaysBehindItsReference(bool ownValue)
    {
        Expression twice = ownValue ? new StringLiteral() { Value = "x" } : Field(1);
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
                Expressions = [twice],
                Emit = [6, 2, 4, 5, 6]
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
                RightKeys = [Field(5)],
                Emit = [1, 2, 3, 4, 6, 7]
            }
        };
        StoresMatchTheRewrite(KeyedSinkForReferenceOwnership(outer));
    }

    // A filter between the place and the join reads nothing
    [Fact]
    public void AnUnreadSecondNameBehindAFilterStaysBehindItsReference()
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
                Emit = [6, 2, 4, 5, 6]
            }
        };
        var filter = new FilterRelation() { Input = inner, Condition = new BoolLiteral() { Value = true } };
        var third = Wide("c", 2, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = filter,
                Right = third,
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(5)],
                Emit = [1, 2, 3, 4, 6, 7]
            }
        };
        StoresMatchTheRewrite(KeyedSinkForReferenceOwnership(outer));
    }
}
