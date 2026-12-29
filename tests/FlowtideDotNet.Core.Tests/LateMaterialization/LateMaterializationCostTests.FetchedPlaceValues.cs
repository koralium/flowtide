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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Admitted stores and their sizes, against what the rewrite builds
    private static void StoresMatchTheRewrite(Plan plan, int parallelism = 1)
    {
        var (report, connectors, functions) = Analyze(plan, parallelism, sinkKeys: [0]);
        var estimated = report.MidPlan.Where(x => x.Admitted && (x.Positions.Count > 0 || x.References > 0)).Select(x => x.Positions.Count + x.References).Order().ToList();
        var detail = string.Join("; ", report.MidPlan.Select(x => $"adm={x.Admitted} pos=[{string.Join(",", x.Positions)}] refs={x.References}"));
        LateMaterializationPass.Run(plan, connectors, functions, parallelism, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, parallelism);
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Select(x => x.RowStore!.StoredColumns.Count).Order().ToList();
        Assert.True(estimated.SequenceEqual(built), $"estimated [{string.Join(",", estimated)}] ({detail}), built [{string.Join(",", built)}]");
    }
    // An inner place keeps two texts, or two references
    private static (Plan Plan, StoreDataColumnsRelation Inner, StoreDataColumnsRelation Outer) TwoTextsReadBehindAPlace(string prefix, bool readBoth)
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = Wide(prefix + "a", 1, new StringType()),
                Right = Wide(prefix + "b", 2, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(2)],
                Emit = [1, 3, 4]
            }
        };
        var third = Wide("c", 3, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        // The join reads a's text, or every text
        List<FieldReference> leftKeys = readBoth ? [Field(0), Field(1), Field(2)] : [Field(0)];
        List<FieldReference> rightKeys = readBoth ? [Field(3), Field(4), Field(5)] : [Field(3)];
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = third,
                Type = JoinType.Inner,
                LeftKeys = leftKeys,
                RightKeys = rightKeys,
                Emit = readBoth ? [0, 1, 2, 6] : [0, 1, 2, 4, 5]
            }
        };
        int length = readBoth ? 4 : 5;
        var keyed = new ProjectRelation()
        {
            Input = outer,
            Expressions = [new NumericLiteral() { Value = 1 }],
            Emit = [length, .. Enumerable.Range(0, length)]
        };
        return (Write(keyed, length + 1), inner, outer);
    }

    [Theory]
    [InlineData("", false)]
    [InlineData("", true)]
    [InlineData("plain", false)]
    [InlineData("plain", true)]
    public void AColumnFetchedRightBehindAPlaceIsCountedAsTheRewriteKeepsIt(string prefix, bool readBoth)
    {
        StoresMatchTheRewrite(TwoTextsReadBehindAPlace(prefix, readBoth).Plan);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void UnderParallelismAKeyReadBehindAPlaceIsCountedAsTheRewriteKeepsIt(int keysGoingOn)
    {
        StoresMatchTheRewrite(KeyReadBehindAPlace(keysGoingOn).Plan, 2);
    }

    // A join above the place reads a's key
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AKeyAJoinReadsRightBehindAPlaceIsNoValueThePlaceStores(bool outerPlace)
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = Wide("a", 2, new StringType()),
                Right = Wide("b", 0),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(3)],
                Emit = [0, 1, 2]
            }
        };
        var join = new MergeJoinRelation()
        {
            Left = inner,
            Right = Wide("c", 2, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)],
            Emit = [0, 1, 2, 4, 5]
        };
        Relation top = outerPlace ? new StoreDataColumnsRelation() { Input = join } : join;
        StoresMatchTheRewrite(KeyedSinkForReferenceOwnership(top));
    }

    // The place gives a's text twice, the join reads whole rows
    [Fact]
    public void ASecondNameOfAColumnFetchedBehindAPlaceIsAValueToo()
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new ProjectRelation()
            {
                Input = Wide("a", 2, new StringType()),
                Expressions = [Field(1)],
                Emit = [1, 2, 3]
            }
        };
        var third = Wide("c", 1, new StringType());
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
                Emit = [0, 1, 2, 4]
            }
        };
        StoresMatchTheRewrite(KeyedSinkForReferenceOwnership(outer), 2);
    }

    // The join reads one of two names of a's text
    [Fact]
    public void AnUnreadSecondNameOfAFetchedColumnStaysBehindItsReference()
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
}
